"""
QQ Bot platform adapter.

Supports:
- WebSocket long connection for real-time message delivery
- C2C (direct message), group, and guild/channel message types
- Token bootstrap and automatic refresh for 2-hour access token lifecycle
- Inbound text, basic attachments, and media caching
- Outbound text, images, and documents via two-step upload flow
- Typed target routing (c2c, group, guild)
- Gateway allowlist integration via QQBOT_ALLOWED_USERS
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import os
import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

try:
    import aiohttp
    import websockets
    from websockets import WebSocketClientProtocol
except ImportError:
    aiohttp = None
    websockets = None
    WebSocketClientProtocol = Any

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
    cache_document_from_bytes,
    cache_image_from_bytes,
    cache_image_from_url,
)

logger = logging.getLogger(__name__)

QQBOT_AVAILABLE = aiohttp is not None and websockets is not None

# QQ Bot API endpoints
_QQBOT_API_BASE = "https://api.sgroup.qq.com"
_QQBOT_TOKEN_URL = "https://bots.qq.com/app/getAppAccessToken"
_QQBOT_GATEWAY_URL = "https://api.sgroup.qq.com/gateway"

# WebSocket op codes
_WS_OP_HEARTBEAT = 1
_WS_OP_IDENTIFY = 2
_WS_OP_HEARTBEAT_ACK = 3
_WS_OP_MESSAGE = 5
_WS_OP_RESUME = 6
_WS_OP_RECONNECT = 7
_WS_OP_INVALID_SESSION = 9
_WS_OP_HELLO = 10
_WS_OP_DISPATCH = 0

# Intent flags
_INTENT_DIRECT_MESSAGE = 1 << 12
_INTENT_GROUP_AND_C2C = 1 << 25
_INTENT_GUILD_MESSAGES = 1 << 30
_FULL_INTENTS = _INTENT_DIRECT_MESSAGE | _INTENT_GROUP_AND_C2C | _INTENT_GUILD_MESSAGES

# Media file types
_MEDIA_FILE_TYPE_IMAGE = 1
_MEDIA_FILE_TYPE_VIDEO = 2
_MEDIA_FILE_TYPE_VOICE = 3
_MEDIA_FILE_TYPE_FILE = 4

# Reconnect configuration
_RECONNECT_DELAYS = [1000, 2000, 5000, 10000, 30000, 60000]
_MAX_RECONNECT_ATTEMPTS = 100

# Media upload extensions
_IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp"}
_AUDIO_EXTENSIONS = {".ogg", ".mp3", ".wav", ".m4a", ".aac", ".flac", ".opus", ".webm"}
_VIDEO_EXTENSIONS = {".mp4", ".mov", ".avi", ".mkv", ".webm", ".m4v", ".3gp"}


def _get_next_msg_seq(msg_id: Optional[str]) -> int:
    """Generate msg_seq from an inbound msg_id using the QQ protocol formula.

    This mirrors the OpenClaw getNextMsgSeq(msgId) implementation.
    Returns a number in the 0..65535 range derived from msg_id and current time.
    If msg_id is None (proactive send), returns 1.
    """
    if not msg_id:
        return 1
    time_part = int(time.time()) % 100_000_000
    random_part = random.randint(0, 65535)
    return (time_part ^ random_part) % 65536


def check_qqbot_requirements() -> bool:
    """Check if QQBot dependencies are available."""
    return QQBOT_AVAILABLE


def _detect_media_type(filename: str) -> str:
    """Detect media type from filename extension."""
    ext = os.path.splitext(filename.lower())[1]
    if ext in _IMAGE_EXTENSIONS:
        return "image/" + ext.lstrip(".")
    if ext in _AUDIO_EXTENSIONS:
        return "audio/" + ext.lstrip(".")
    if ext in _VIDEO_EXTENSIONS:
        return "video/" + ext.lstrip(".")
    return "application/octet-stream"


@dataclass
class QQBotAccount:
    """Resolved QQ Bot account configuration."""

    app_id: str
    client_secret: str
    account_id: str = "default"
    markdown_support: bool = True
    allow_from: Optional[List[str]] = None
    allow_all: bool = False


class QQBotAdapter(BasePlatformAdapter):
    """
    QQ Bot platform adapter.

    Handles:
    - WebSocket connection with automatic reconnect
    - Token bootstrap and refresh
    - Message receive and normalization
    - Outbound send with typed target routing
    - Media upload via two-step flow
    """

    MAX_MESSAGE_LENGTH = 5000
    # QQ Bot delivery uses send-only semantics here; we do not implement
    # edit_message(), so streaming must avoid edit-dependent cursors.
    SUPPORTS_MESSAGE_EDITING = False

    def __init__(self, config: PlatformConfig):
        super().__init__(config, Platform.QQBOT)
        self._ws: Optional[WebSocketClientProtocol] = None
        self._running = False
        self._reconnect_attempts = 0
        self._heartbeat_task: Optional[asyncio.Task] = None
        self._receive_task: Optional[asyncio.Task] = None
        self._reconnect_task: Optional[asyncio.Task] = None
        self._access_token: Optional[str] = None
        self._token_expires_at: float = 0
        self._session_id: Optional[str] = None
        self._last_seq: Optional[int] = None
        self._account: Optional[QQBotAccount] = None
        self._pending_heartbeat_ack = False
        self._heartbeat_seq = 0
        self._heartbeat_interval_ms = 25000
        self._account_id = "default"

    def _get_account(self) -> QQBotAccount:
        """Get or create the QQ Bot account configuration."""
        if self._account is None:
            extra = self.config.extra or {}
            allow_from = extra.get("allow_from", [])
            if isinstance(allow_from, str):
                allow_from = [u.strip() for u in allow_from.split(",") if u.strip()]
            self._account = QQBotAccount(
                app_id=extra.get("app_id", ""),
                client_secret=extra.get("client_secret", ""),
                markdown_support=extra.get("markdown_support", True),
                allow_from=allow_from,
                allow_all=extra.get("allow_all", False),
            )
        return self._account

    async def _fetch_access_token(self) -> str:
        """Fetch a new access token using app_id and client_secret."""
        account = self._get_account()
        payload = {
            "appId": account.app_id,
            "clientSecret": account.client_secret,
        }
        headers = {"Content-Type": "application/json"}
        async with aiohttp.ClientSession() as session:
            async with session.post(
                _QQBOT_TOKEN_URL, json=payload, headers=headers
            ) as resp:
                if resp.status != 200:
                    error_text = await resp.text()
                    raise RuntimeError(
                        f"Failed to get QQ access token: {resp.status} {error_text}"
                    )
                result = await resp.json()
                self._access_token = result.get("access_token", "")
                try:
                    expires_in = int(result.get("expires_in", 7200))
                except (TypeError, ValueError):
                    expires_in = 7200
                self._token_expires_at = time.time() + expires_in - 300
                return self._access_token

    async def _get_valid_token(self) -> str:
        """Get a valid access token, refreshing if necessary."""
        if self._access_token and time.time() < self._token_expires_at:
            return self._access_token
        return await self._fetch_access_token()

    async def _fetch_gateway_url(self, token: str) -> str:
        """Fetch the WebSocket gateway URL."""
        headers = {"Authorization": f"QQBot {token}"}
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{_QQBOT_API_BASE}/gateway", headers=headers
            ) as resp:
                if resp.status != 200:
                    raise RuntimeError(f"Failed to get QQ gateway URL: {resp.status}")
                result = await resp.json()
                return result.get("url", "wss://api.sgroup.qq.com:443/wss")

    def _build_identify_payload(self, token: str) -> Dict[str, Any]:
        """Build the IDENTIFY payload for WebSocket connection."""
        return {
            "op": _WS_OP_IDENTIFY,
            "d": {
                "token": f"QQBot {token}",
                "intents": _FULL_INTENTS,
                "shard": [0, 1],
                "properties": {
                    "$os": "linux",
                    "$browser": "hermes-agent",
                    "$device": "hermes-agent",
                },
            },
        }

    def _build_resume_payload(self, token: str) -> Dict[str, Any]:
        """Build the RESUME payload for WebSocket reconnection."""
        return {
            "op": _WS_OP_RESUME,
            "d": {
                "token": f"QQBot {token}",
                "session_id": self._session_id,
                "seq": self._last_seq,
            },
        }

    def _build_heartbeat_payload(self) -> Dict[str, Any]:
        """Build a heartbeat payload."""
        self._heartbeat_seq += 1
        return {
            "op": _WS_OP_HEARTBEAT,
            "d": self._last_seq,
        }

    async def connect(self) -> bool:
        """Connect to QQ Bot WebSocket gateway."""
        if not QQBOT_AVAILABLE:
            logger.error("[%s] aiohttp or websockets not installed", self.name)
            return False

        account = self._get_account()
        if not account.app_id or not account.client_secret:
            logger.error(
                "[%s] QQBot not configured (missing app_id or client_secret)", self.name
            )
            return False

        if not self._acquire_platform_lock(
            f"qqbot-app-id:{account.app_id}", account.app_id, "QQBot app"
        ):
            return False

        try:
            token = await self._fetch_access_token()
            gateway_url = await self._fetch_gateway_url(token)

            full_url = (
                gateway_url
                if gateway_url.startswith("wss://")
                else f"wss://{gateway_url}"
            )
            headers = {"Authorization": f"QQBot {token}"}

            connect_sig = inspect.signature(websockets.connect)
            header_kw = (
                "additional_headers"
                if "additional_headers" in connect_sig.parameters
                else "extra_headers"
            )
            self._ws = await websockets.connect(full_url, **{header_kw: headers})
            self._running = True
            logger.info("[%s] Connected to QQ Bot gateway", self.name)

            self._mark_connected()
            self._reconnect_attempts = 0

            self._receive_task = asyncio.create_task(self._receive_loop())

            return True

        except Exception as e:
            self._release_platform_lock()
            message = f"QQBot startup failed: {e}"
            self._set_fatal_error("qqbot_connect_error", message, retryable=True)
            logger.error(
                "[%s] Failed to connect to QQ Bot: %s", self.name, e, exc_info=True
            )
            return False

    async def _heartbeat_loop(self) -> None:
        """Send periodic heartbeats to the QQ gateway."""
        while self._running and self._ws:
            await asyncio.sleep(max(self._heartbeat_interval_ms, 1000) / 1000)
            if not self._running or not self._ws:
                break
            try:
                self._pending_heartbeat_ack = True
                await self._ws.send(json.dumps(self._build_heartbeat_payload()))
            except Exception as e:
                logger.warning("[%s] Heartbeat send failed: %s", self.name, e)
                break

    async def _receive_loop(self) -> None:
        """Receive and process messages from the QQ gateway."""
        while self._running and self._ws:
            try:
                message = await self._ws.recv()
                await self._handle_dispatch(message)
            except websockets.exceptions.ConnectionClosed:
                if self._running:
                    logger.warning("[%s] QQ WebSocket closed unexpectedly", self.name)
                    await self._handle_disconnect()
                break
            except Exception as e:
                if self._running:
                    logger.error(
                        "[%s] QQ receive error: %s", self.name, e, exc_info=True
                    )
                    await self._handle_disconnect()
                break

    async def _handle_dispatch(self, raw_message: str) -> None:
        """Handle a dispatched message from the gateway."""
        try:
            msg = json.loads(raw_message)
        except json.JSONDecodeError:
            return

        op = msg.get("op")
        data = msg.get("d", {})
        seq = msg.get("s")

        if seq is not None:
            self._last_seq = seq

        if op == _WS_OP_HELLO:
            heartbeat_interval = data.get("heartbeat_interval")
            try:
                if heartbeat_interval is not None:
                    self._heartbeat_interval_ms = int(heartbeat_interval)
            except (TypeError, ValueError):
                self._heartbeat_interval_ms = 25000

            token = await self._get_valid_token()
            if self._session_id and self._last_seq is not None:
                await self._ws.send(json.dumps(self._build_resume_payload(token)))
            else:
                await self._ws.send(json.dumps(self._build_identify_payload(token)))

            if self._heartbeat_task:
                self._heartbeat_task.cancel()
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        elif op == _WS_OP_DISPATCH:
            t = msg.get("t", "")
            if t == "READY":
                self._session_id = data.get("session_id")
                logger.info("[%s] QQ session ready: %s", self.name, self._session_id)
            elif t == "RESUMED":
                logger.info("[%s] QQ session resumed", self.name)
            elif t in (
                "C2C_MESSAGE_CREATE",
                "C2C_MESSAGE_RECALL",
                "DIRECT_MESSAGE_CREATE",
                "DIRECT_MESSAGE_RECALL",
            ):
                await self._handle_c2c_message(data)
            elif t in ("GROUP_AT_MESSAGE_CREATE", "GROUP_MESSAGE_RECALL"):
                await self._handle_group_message(data)
            elif t in ("AT_MESSAGE_CREATE", "GUILD_MESSAGE_CREATE"):
                await self._handle_guild_message(data)
        elif op == _WS_OP_HEARTBEAT_ACK:
            self._pending_heartbeat_ack = False
        elif op == _WS_OP_RECONNECT:
            logger.info("[%s] QQ gateway requested reconnect", self.name)
            await self._handle_disconnect()
        elif op == _WS_OP_INVALID_SESSION:
            can_resume = bool(data)
            logger.warning(
                "[%s] QQ gateway invalid session (can_resume=%s)",
                self.name,
                can_resume,
            )
            if not can_resume:
                self._session_id = None
                self._last_seq = None
                self._access_token = None
                self._token_expires_at = 0
            await self._handle_disconnect()

    async def _handle_c2c_message(self, data: Dict[str, Any]) -> None:
        """Handle incoming C2C (direct message) events."""
        author = data.get("author", {})
        author_id = author.get("id", "")
        if not author_id:
            return

        if self._is_self_message(author_id):
            return

        content = data.get("content", "")
        message_id = data.get("id", "")
        timestamp_str = data.get("timestamp", "")

        try:
            if timestamp_str:
                ts = datetime.fromisoformat(timestamp_str.replace("Z", "+00:00"))
            else:
                ts = datetime.now()
        except (ValueError, TypeError):
            ts = datetime.now()

        attachments = data.get("attachments", [])
        media_urls, media_types = await self._process_attachments(attachments)

        event = MessageEvent(
            text=content,
            message_type=MessageType.TEXT if not media_urls else MessageType.PHOTO,
            message_id=message_id,
            raw_message=data,
            media_urls=media_urls,
            media_types=media_types,
            timestamp=ts,
            source=self._build_session_source(
                chat_type="dm",
                chat_id=f"c2c:{author_id}",
                user_id=author_id,
                user_name=author.get("username", ""),
            ),
        )
        await self.handle_message(event)

    async def _handle_group_message(self, data: Dict[str, Any]) -> None:
        """Handle incoming group message events."""
        author = data.get("author", {})
        author_id = author.get("id", "")
        if not author_id:
            return

        if self._is_self_message(author_id):
            return

        content = data.get("content", "")
        message_id = data.get("id", "")
        timestamp_str = data.get("timestamp", "")
        group_openid = data.get("group_openid", "")

        if not group_openid:
            return

        try:
            if timestamp_str:
                ts = datetime.fromisoformat(timestamp_str.replace("Z", "+00:00"))
            else:
                ts = datetime.now()
        except (ValueError, TypeError):
            ts = datetime.now()

        attachments = data.get("attachments", [])
        media_urls, media_types = await self._process_attachments(attachments)

        chat_id = f"group:{group_openid}"
        event = MessageEvent(
            text=content,
            message_type=MessageType.TEXT if not media_urls else MessageType.PHOTO,
            message_id=message_id,
            raw_message=data,
            media_urls=media_urls,
            media_types=media_types,
            timestamp=ts,
            source=self._build_session_source(
                chat_type="group",
                chat_id=chat_id,
                user_id=author_id,
                user_name=author.get("username", ""),
            ),
        )
        await self.handle_message(event)

    async def _handle_guild_message(self, data: Dict[str, Any]) -> None:
        """Handle incoming guild/channel message events."""
        author = data.get("author", {})
        author_id = author.get("id", "")
        if not author_id:
            return

        if self._is_self_message(author_id):
            return

        content = data.get("content", "")
        message_id = data.get("id", "")
        timestamp_str = data.get("timestamp", "")
        channel_id = data.get("channel_id", "")

        if not channel_id:
            return

        try:
            if timestamp_str:
                ts = datetime.fromisoformat(timestamp_str.replace("Z", "+00:00"))
            else:
                ts = datetime.now()
        except (ValueError, TypeError):
            ts = datetime.now()

        attachments = data.get("attachments", [])
        media_urls, media_types = await self._process_attachments(attachments)

        chat_id = f"guild:{channel_id}"
        event = MessageEvent(
            text=content,
            message_type=MessageType.TEXT if not media_urls else MessageType.PHOTO,
            message_id=message_id,
            raw_message=data,
            media_urls=media_urls,
            media_types=media_types,
            timestamp=ts,
            source=self._build_session_source(
                chat_type="guild",
                chat_id=chat_id,
                user_id=author_id,
                user_name=author.get("username", ""),
            ),
        )
        await self.handle_message(event)

    def _is_self_message(self, author_id: str) -> bool:
        """Check if the message was sent by the bot itself."""
        return False

    async def _process_attachments(
        self, attachments: List[Dict[str, Any]]
    ) -> Tuple[List[str], List[str]]:
        """Process message attachments and cache them locally."""
        media_urls = []
        media_types = []

        for att in attachments:
            url = att.get("url", "")
            content_type = att.get("content_type", "")
            if not url:
                continue

            try:
                if content_type.startswith("image/"):
                    cached_path = await cache_image_from_url(url, ext=".jpg")
                    media_urls.append(cached_path)
                    media_types.append(content_type)
                elif content_type.startswith("audio/"):
                    from gateway.platforms.base import cache_audio_from_bytes
                    import httpx

                    async with httpx.AsyncClient() as client:
                        resp = await client.get(url)
                        cached_path = cache_audio_from_bytes(resp.content, ext=".ogg")
                        media_urls.append(cached_path)
                        media_types.append(content_type)
                else:
                    from gateway.platforms.base import cache_document_from_bytes
                    import httpx

                    async with httpx.AsyncClient() as client:
                        resp = await client.get(url)
                        fname = url.split("/")[-1] or "document"
                        cached_path = cache_document_from_bytes(resp.content, fname)
                        media_urls.append(cached_path)
                        media_types.append(content_type)
            except Exception as e:
                logger.warning("[%s] Failed to cache attachment: %s", self.name, e)

        return media_urls, media_types

    def _build_session_source(
        self,
        chat_type: str,
        chat_id: str,
        user_id: str,
        user_name: str = "",
    ):
        """Build a SessionSource for the message."""
        from gateway.session import SessionSource

        return SessionSource(
            platform=Platform.QQBOT,
            chat_id=chat_id,
            user_id=user_id,
            user_name=user_name,
            chat_type=chat_type,
        )

    async def _handle_disconnect(self) -> None:
        """Handle gateway disconnection with reconnect logic."""
        self._running = False

        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            self._heartbeat_task = None

        if self._ws:
            try:
                await self._ws.close()
            except Exception:
                pass
            self._ws = None

        if self.has_fatal_error:
            return

        if self._reconnect_attempts >= _MAX_RECONNECT_ATTEMPTS:
            message = "Max QQ reconnect attempts reached"
            self._set_fatal_error("qqbot_max_reconnects", message, retryable=False)
            return

        delay = _RECONNECT_DELAYS[
            min(self._reconnect_attempts, len(_RECONNECT_DELAYS) - 1)
        ]
        self._reconnect_attempts += 1
        logger.info(
            "[%s] Reconnecting to QQ in %dms (attempt %d)",
            self.name,
            delay,
            self._reconnect_attempts,
        )
        if self._reconnect_task and not self._reconnect_task.done():
            return

        async def _delayed_reconnect() -> None:
            try:
                await asyncio.sleep(delay / 1000)
                await self.connect()
            except asyncio.CancelledError:
                raise
            finally:
                self._reconnect_task = None

        self._reconnect_task = asyncio.create_task(_delayed_reconnect())

    async def disconnect(self) -> None:
        """Disconnect from QQ Bot gateway."""
        self._running = False

        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            self._heartbeat_task = None

        if self._receive_task:
            self._receive_task.cancel()
            self._receive_task = None

        if self._reconnect_task:
            self._reconnect_task.cancel()
            self._reconnect_task = None

        if self._ws:
            try:
                await self._ws.close()
            except Exception:
                pass
            self._ws = None

        self._release_platform_lock()
        self._mark_disconnected()
        logger.info("[%s] Disconnected from QQ Bot", self.name)

    def _parse_target(self, chat_id: str) -> Tuple[str, str]:
        """
        Parse a typed QQ target into (target_type, target_id).

        Formats:
        - c2c:<openid> - Direct message
        - dm:<openid> - Direct message (alias for c2c)
        - group:<group_openid> - Group message
        - guild:<channel_id> - Guild/channel message
        - <raw_id> - Default to C2C
        """
        if ":" in chat_id:
            parts = chat_id.split(":", 1)
            target_type = parts[0]
            if target_type == "dm":
                target_type = "c2c"
            return target_type, parts[1]
        return "c2c", chat_id

    async def _api_request(
        self,
        method: str,
        path: str,
        token: str,
        body: Optional[Dict[str, Any]] = None,
        timeout: int = 30,
    ) -> Dict[str, Any]:
        """Make an API request to QQ Bot API."""
        url = f"{_QQBOT_API_BASE}{path}"
        headers = {
            "Authorization": f"QQBot {token}",
            "Content-Type": "application/json",
        }
        async with aiohttp.ClientSession() as session:
            async with session.request(
                method, url, json=body, headers=headers, timeout=timeout
            ) as resp:
                data = await resp.json()
                if resp.status >= 400:
                    raise RuntimeError(f"QQ API error {resp.status}: {data}")
                return data

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send a message to a QQ chat."""
        if not self._ws or not self._running:
            return SendResult(success=False, error="Not connected")

        if not content or not content.strip():
            return SendResult(success=True, message_id=None)

        try:
            token = await self._get_valid_token()
            target_type, target_id = self._parse_target(chat_id)
            account = self._get_account()

            payload = self._build_send_payload(
                target_type, target_id, content, reply_to, account.markdown_support
            )

            if target_type == "c2c":
                result = await self._api_request(
                    "POST", f"/v2/users/{target_id}/messages", token, payload
                )
            elif target_type == "group":
                result = await self._api_request(
                    "POST", f"/v2/groups/{target_id}/messages", token, payload
                )
            elif target_type == "guild":
                result = await self._api_request(
                    "POST", f"/channels/{target_id}/messages", token, payload
                )
            else:
                return SendResult(
                    success=False, error=f"Unknown target type: {target_type}"
                )

            msg_id = result.get("id", str(uuid.uuid4()))
            return SendResult(success=True, message_id=msg_id)

        except Exception as e:
            logger.error(
                "[%s] Failed to send QQ message: %s", self.name, e, exc_info=True
            )
            return SendResult(success=False, error=str(e))

    def _build_send_payload(
        self,
        target_type: str,
        target_id: str,
        content: str,
        reply_to: Optional[str],
        markdown: bool,
    ) -> Dict[str, Any]:
        """Build the message payload for sending."""
        content = content[: self.MAX_MESSAGE_LENGTH]
        msg_seq = _get_next_msg_seq(reply_to)

        if markdown:
            payload: Dict[str, Any] = {
                "markdown": {"content": content},
                "msg_type": 2,
                "msg_seq": msg_seq,
            }
            if reply_to:
                payload["msg_id"] = reply_to
            return payload
        else:
            payload: Dict[str, Any] = {
                "content": content,
                "msg_type": 0,
                "msg_seq": msg_seq,
            }
            if reply_to:
                payload["msg_id"] = reply_to
            return payload

    async def send_image(
        self,
        chat_id: str,
        image_url: str,
        caption: Optional[str] = None,
        reply_to: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> SendResult:
        """Send an image to a QQ chat using two-step upload."""
        try:
            import httpx

            token = await self._get_valid_token()
            target_type, target_id = self._parse_target(chat_id)

            if image_url.startswith("http://") or image_url.startswith("https://"):
                async with httpx.AsyncClient() as client:
                    resp = await client.get(image_url, timeout=30.0)
                    resp.raise_for_status()
                    image_data = resp.content
            else:
                with open(image_url, "rb") as f:
                    image_data = f.read()

            upload_result = await self._upload_media(
                token,
                target_type,
                target_id,
                _MEDIA_FILE_TYPE_IMAGE,
                image_data,
                "image.jpg",
            )
            if "error" in upload_result:
                return SendResult(success=False, error=upload_result["error"])

            file_info = upload_result.get("file_info", "")

            content = caption or ""
            msg_seq = _get_next_msg_seq(reply_to)
            payload = {
                "content": content,
                "media": {"file_info": file_info},
                "msg_type": 7,
                "msg_seq": msg_seq,
            }
            if reply_to:
                payload["msg_id"] = reply_to

            if target_type == "c2c":
                result = await self._api_request(
                    "POST", f"/v2/users/{target_id}/messages", token, payload
                )
            elif target_type == "group":
                result = await self._api_request(
                    "POST", f"/v2/groups/{target_id}/messages", token, payload
                )
            elif target_type == "guild":
                result = await self._api_request(
                    "POST", f"/channels/{target_id}/messages", token, payload
                )
            else:
                return SendResult(
                    success=False, error=f"Unknown target type: {target_type}"
                )

            return SendResult(success=True, message_id=result.get("id"))

        except Exception as e:
            logger.error(
                "[%s] Failed to send QQ image: %s", self.name, e, exc_info=True
            )
            return SendResult(success=False, error=str(e))

    async def _upload_media(
        self,
        token: str,
        target_type: str,
        target_id: str,
        file_type: int,
        file_data: bytes,
        file_name: str,
    ) -> Dict[str, Any]:
        """Upload media to QQ and return file_info for inclusion in message."""
        if target_type == "c2c":
            path = f"/v2/users/{target_id}/files"
        elif target_type == "group":
            path = f"/v2/groups/{target_id}/files"
        elif target_type == "guild":
            path = f"/channels/{target_id}/files"
        else:
            return {"error": f"Unknown target type: {target_type}"}

        url = f"{_QQBOT_API_BASE}{path}"
        headers = {"Authorization": f"QQBot {token}"}

        form = aiohttp.FormData()
        form.add_field("file_type", str(file_type))
        form.add_field("srv_id", target_id)
        form.add_field(
            "file",
            file_data,
            filename=file_name,
            content_type="application/octet-stream",
        )

        async with aiohttp.ClientSession() as session:
            async with session.post(
                url, data=form, headers=headers, timeout=120
            ) as resp:
                if resp.status != 200:
                    error_text = await resp.text()
                    return {"error": f"Upload failed: {resp.status} {error_text}"}
                result = await resp.json()
                return result.get("data", {})

    async def send_document(
        self,
        chat_id: str,
        file_path: str,
        caption: Optional[str] = None,
        file_name: Optional[str] = None,
        reply_to: Optional[str] = None,
        **kwargs,
    ) -> SendResult:
        """Send a document to a QQ chat using two-step upload."""
        try:
            token = await self._get_valid_token()
            target_type, target_id = self._parse_target(chat_id)

            with open(file_path, "rb") as f:
                file_data = f.read()

            fname = file_name or os.path.basename(file_path)
            media_type = _detect_media_type(fname)

            upload_result = await self._upload_media(
                token, target_type, target_id, _MEDIA_FILE_TYPE_FILE, file_data, fname
            )
            if "error" in upload_result:
                return SendResult(success=False, error=upload_result["error"])

            file_info = upload_result.get("file_info", "")

            content = caption or f"📎 {fname}"
            msg_seq = _get_next_msg_seq(reply_to)
            payload = {
                "content": content,
                "media": {"file_info": file_info},
                "msg_type": 7,
                "msg_seq": msg_seq,
            }
            if reply_to:
                payload["msg_id"] = reply_to

            if target_type == "c2c":
                result = await self._api_request(
                    "POST", f"/v2/users/{target_id}/messages", token, payload
                )
            elif target_type == "group":
                result = await self._api_request(
                    "POST", f"/v2/groups/{target_id}/messages", token, payload
                )
            elif target_type == "guild":
                result = await self._api_request(
                    "POST", f"/channels/{target_id}/messages", token, payload
                )
            else:
                return SendResult(
                    success=False, error=f"Unknown target type: {target_type}"
                )

            return SendResult(success=True, message_id=result.get("id"))

        except Exception as e:
            logger.error(
                "[%s] Failed to send QQ document: %s", self.name, e, exc_info=True
            )
            return SendResult(success=False, error=str(e))

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        """Get information about a QQ chat."""
        target_type, target_id = self._parse_target(chat_id)
        return {
            "name": f"{target_type}:{target_id}",
            "type": target_type,
            "chat_id": chat_id,
        }

    def format_message(self, content: str) -> str:
        """Format a message for QQ rendering."""
        return content

    def truncate_message(self, content: str, max_length: int, len_fn=None) -> List[str]:
        """Truncate message content to fit within length limits."""
        if len_fn:
            if len_fn(content) <= max_length:
                return [content]
            chunks = []
            while len_fn(content) > max_length:
                for i in range(min(len(content), max_length * 2), 0, -1):
                    if len_fn(content[:i]) <= max_length:
                        chunks.append(content[:i])
                        content = content[i:]
                        break
            if content:
                chunks.append(content)
            return chunks
        else:
            return [
                content[i : i + max_length] for i in range(0, len(content), max_length)
            ]

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        """Send typing indicator to QQ (not directly supported, no-op)."""
        pass

    def get_pending_message(self, session_key: str) -> Optional[MessageEvent]:
        """Get a pending message for a session."""
        return self._pending_messages.get(session_key)
