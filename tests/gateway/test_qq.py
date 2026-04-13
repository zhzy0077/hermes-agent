"""Tests for the QQ Bot gateway adapter."""

import pytest

from gateway.config import Platform, PlatformConfig


def _make_adapter(monkeypatch, **extra):
    monkeypatch.setenv("QQBOT_APP_ID", "1234567890")
    monkeypatch.setenv("QQBOT_CLIENT_SECRET", "test_secret")
    from gateway.platforms.qqbot import QQBotAdapter

    cfg = PlatformConfig(
        enabled=True,
        extra={
            "app_id": "1234567890",
            "client_secret": "test_secret",
            **extra,
        },
    )
    return QQBotAdapter(cfg)


class TestQQBotPlatformEnum:
    def test_qqbot_enum_exists(self):
        assert Platform.QQBOT.value == "qqbot"


class TestQQBotConfigLoading:
    def test_apply_env_overrides_qqbot(self, monkeypatch):
        monkeypatch.setenv("QQBOT_APP_ID", "1234567890")
        monkeypatch.setenv("QQBOT_CLIENT_SECRET", "test_secret")
        monkeypatch.setenv("QQBOT_ALLOWED_USERS", "user1,user2")
        monkeypatch.setenv("QQBOT_MARKDOWN_SUPPORT", "false")
        from gateway.config import GatewayConfig, _apply_env_overrides

        config = GatewayConfig()
        _apply_env_overrides(config)
        assert Platform.QQBOT in config.platforms
        qc = config.platforms[Platform.QQBOT]
        assert qc.enabled is True
        assert qc.extra["app_id"] == "1234567890"
        assert qc.extra["client_secret"] == "test_secret"
        assert qc.extra["allow_from"] == ["user1", "user2"]
        assert qc.extra["markdown_support"] is False

    def test_connected_platforms_includes_qqbot(self, monkeypatch):
        monkeypatch.setenv("QQBOT_APP_ID", "1234567890")
        monkeypatch.setenv("QQBOT_CLIENT_SECRET", "test_secret")
        from gateway.config import GatewayConfig, _apply_env_overrides

        config = GatewayConfig()
        _apply_env_overrides(config)
        assert Platform.QQBOT in config.get_connected_platforms()

    def test_not_connected_without_app_id(self, monkeypatch):
        monkeypatch.delenv("QQBOT_APP_ID", raising=False)
        monkeypatch.setenv("QQBOT_CLIENT_SECRET", "test_secret")
        from gateway.config import GatewayConfig, _apply_env_overrides

        config = GatewayConfig()
        _apply_env_overrides(config)
        assert Platform.QQBOT not in config.get_connected_platforms()

    def test_not_connected_without_client_secret(self, monkeypatch):
        monkeypatch.setenv("QQBOT_APP_ID", "1234567890")
        monkeypatch.delenv("QQBOT_CLIENT_SECRET", raising=False)
        from gateway.config import GatewayConfig, _apply_env_overrides

        config = GatewayConfig()
        _apply_env_overrides(config)
        assert Platform.QQBOT not in config.get_connected_platforms()


class TestQQBotHelpers:
    def test_check_requirements(self, monkeypatch):
        from gateway.platforms.qqbot import check_qqbot_requirements

        assert check_qqbot_requirements() is True

    def test_qqbot_does_not_support_message_editing(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        assert adapter.SUPPORTS_MESSAGE_EDITING is False

    def test_format_message_passes_through(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        assert adapter.format_message("Hello **world**") == "Hello **world**"

    def test_get_chat_info_returns_target_info(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        import asyncio

        info = asyncio.get_event_loop().run_until_complete(
            adapter.get_chat_info("c2c:u_12345")
        )
        assert info["type"] == "c2c"
        assert info["chat_id"] == "c2c:u_12345"

    def test_get_chat_info_group(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        import asyncio

        info = asyncio.get_event_loop().run_until_complete(
            adapter.get_chat_info("group:g_67890")
        )
        assert info["type"] == "group"
        assert info["chat_id"] == "group:g_67890"


class TestQQBotTargetParsing:
    """_parse_target handles all QQ target formats including dm alias."""

    def test_c2c_target(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        target_type, target_id = adapter._parse_target("c2c:U123456")
        assert target_type == "c2c"
        assert target_id == "U123456"

    def test_dm_alias_normalized_to_c2c(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        target_type, target_id = adapter._parse_target("dm:U123456")
        assert target_type == "c2c"
        assert target_id == "U123456"

    def test_group_target(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        target_type, target_id = adapter._parse_target("group:G123456")
        assert target_type == "group"
        assert target_id == "G123456"

    def test_guild_target(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        target_type, target_id = adapter._parse_target("guild:C123456")
        assert target_type == "guild"
        assert target_id == "C123456"

    def test_raw_id_defaults_to_c2c(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        target_type, target_id = adapter._parse_target("U123456")
        assert target_type == "c2c"
        assert target_id == "U123456"


class TestQQBotEventRouting:
    """_handle_dispatch routes DIRECT_MESSAGE_CREATE to c2c handler."""

    def test_c2c_message_create_routes_to_c2c_handler(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        import asyncio

        handled = []

        async def mock_handle_c2c(data):
            handled.append("c2c")

        async def mock_handle_group(data):
            handled.append("group")

        async def mock_handle_guild(data):
            handled.append("guild")

        adapter._handle_c2c_message = mock_handle_c2c
        adapter._handle_group_message = mock_handle_group
        adapter._handle_guild_message = mock_handle_guild

        raw = '{"op":0,"t":"C2C_MESSAGE_CREATE","d":{"author":{"id":"U1"},"content":"hi","id":"m1","timestamp":"2024-01-01T00:00:00Z"}}'
        asyncio.get_event_loop().run_until_complete(adapter._handle_dispatch(raw))
        assert handled == ["c2c"]

    def test_direct_message_create_routes_to_c2c_handler(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        import asyncio

        handled = []

        async def mock_handle_c2c(data):
            handled.append("c2c")

        async def mock_handle_group(data):
            handled.append("group")

        async def mock_handle_guild(data):
            handled.append("guild")

        adapter._handle_c2c_message = mock_handle_c2c
        adapter._handle_group_message = mock_handle_group
        adapter._handle_guild_message = mock_handle_guild

        raw = '{"op":0,"t":"DIRECT_MESSAGE_CREATE","d":{"author":{"id":"U2"},"content":"hello","id":"m2","timestamp":"2024-01-01T00:00:00Z"}}'
        asyncio.get_event_loop().run_until_complete(adapter._handle_dispatch(raw))
        assert handled == ["c2c"]

    def test_c2c_message_normalizes_chat_type_to_dm(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        import asyncio

        captured = []

        async def mock_handle_message(event):
            captured.append(event)
            return None

        async def mock_process_attachments(_attachments):
            return [], []

        adapter.handle_message = mock_handle_message
        adapter._process_attachments = mock_process_attachments

        raw = '{"op":0,"t":"C2C_MESSAGE_CREATE","d":{"author":{"id":"U1","username":"alice"},"content":"hi","id":"m1","timestamp":"2024-01-01T00:00:00Z"}}'
        asyncio.get_event_loop().run_until_complete(adapter._handle_dispatch(raw))

        assert len(captured) == 1
        assert captured[0].source.chat_type == "dm"
        assert captured[0].source.chat_id == "c2c:U1"
        assert captured[0].source.user_id == "U1"

    def test_group_at_message_create_routes_to_group_handler(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        import asyncio

        handled = []

        async def mock_handle_c2c(data):
            handled.append("c2c")

        async def mock_handle_group(data):
            handled.append("group")

        async def mock_handle_guild(data):
            handled.append("guild")

        adapter._handle_c2c_message = mock_handle_c2c
        adapter._handle_group_message = mock_handle_group
        adapter._handle_guild_message = mock_handle_guild

        raw = '{"op":0,"t":"GROUP_AT_MESSAGE_CREATE","d":{"author":{"id":"U3"},"content":"group msg","id":"m3","group_openid":"G123","timestamp":"2024-01-01T00:00:00Z"}}'
        asyncio.get_event_loop().run_until_complete(adapter._handle_dispatch(raw))
        assert handled == ["group"]

    def test_at_message_create_routes_to_guild_handler(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        import asyncio

        handled = []

        async def mock_handle_c2c(data):
            handled.append("c2c")

        async def mock_handle_group(data):
            handled.append("group")

        async def mock_handle_guild(data):
            handled.append("guild")

        adapter._handle_c2c_message = mock_handle_c2c
        adapter._handle_group_message = mock_handle_group
        adapter._handle_guild_message = mock_handle_guild

        raw = '{"op":0,"t":"AT_MESSAGE_CREATE","d":{"author":{"id":"U4"},"content":"guild msg","id":"m4","channel_id":"C123","timestamp":"2024-01-01T00:00:00Z"}}'
        asyncio.get_event_loop().run_until_complete(adapter._handle_dispatch(raw))
        assert handled == ["guild"]

    def test_guild_message_create_routes_to_guild_handler(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        import asyncio

        handled = []

        async def mock_handle_c2c(data):
            handled.append("c2c")

        async def mock_handle_group(data):
            handled.append("group")

        async def mock_handle_guild(data):
            handled.append("guild")

        adapter._handle_c2c_message = mock_handle_c2c
        adapter._handle_group_message = mock_handle_group
        adapter._handle_guild_message = mock_handle_guild

        raw = '{"op":0,"t":"GUILD_MESSAGE_CREATE","d":{"author":{"id":"U5"},"content":"guild msg","id":"m5","channel_id":"C456","timestamp":"2024-01-01T00:00:00Z"}}'
        asyncio.get_event_loop().run_until_complete(adapter._handle_dispatch(raw))
        assert handled == ["guild"]

    def test_reconnect_opcode_requests_reconnect(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        import asyncio

        calls = []

        async def mock_handle_disconnect():
            calls.append("disconnect")

        adapter._handle_disconnect = mock_handle_disconnect

        asyncio.get_event_loop().run_until_complete(
            adapter._handle_dispatch('{"op":7,"d":null}')
        )
        assert calls == ["disconnect"]

    def test_invalid_session_clears_resume_state_when_not_resumable(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        import asyncio

        calls = []

        async def mock_handle_disconnect():
            calls.append("disconnect")

        adapter._handle_disconnect = mock_handle_disconnect
        adapter._session_id = "sess_123"
        adapter._last_seq = 42
        adapter._access_token = "cached_token"
        adapter._token_expires_at = 9999999999

        asyncio.get_event_loop().run_until_complete(
            adapter._handle_dispatch('{"op":9,"d":false}')
        )

        assert calls == ["disconnect"]
        assert adapter._session_id is None
        assert adapter._last_seq is None
        assert adapter._access_token is None
        assert adapter._token_expires_at == 0

    def test_invalid_session_preserves_resume_state_when_resumable(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        import asyncio

        calls = []

        async def mock_handle_disconnect():
            calls.append("disconnect")

        adapter._handle_disconnect = mock_handle_disconnect
        adapter._session_id = "sess_123"
        adapter._last_seq = 42
        adapter._access_token = "cached_token"
        adapter._token_expires_at = 9999999999

        asyncio.get_event_loop().run_until_complete(
            adapter._handle_dispatch('{"op":9,"d":true}')
        )

        assert calls == ["disconnect"]
        assert adapter._session_id == "sess_123"
        assert adapter._last_seq == 42
        assert adapter._access_token == "cached_token"
        assert adapter._token_expires_at == 9999999999


class TestQQBotSendPayload:
    """_build_send_payload produces correct shapes for text, markdown, and reply."""

    def test_text_payload(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        payload = adapter._build_send_payload("c2c", "U123", "hello", None, False)
        assert payload["content"] == "hello"
        assert payload["msg_type"] == 0
        assert payload["msg_seq"] == 1  # no reply_to → defaults to 1

    def test_text_payload_with_reply(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        payload = adapter._build_send_payload("c2c", "U123", "hello", "msg_abc", False)
        assert payload["content"] == "hello"
        assert payload["msg_type"] == 0
        assert payload["msg_id"] == "msg_abc"
        assert isinstance(payload["msg_seq"], int)  # derived from msg_id

    def test_markdown_payload(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        payload = adapter._build_send_payload("c2c", "U123", "**bold**", None, True)
        assert payload["markdown"] == {"content": "**bold**"}
        assert payload["msg_type"] == 2
        assert "msg_id" not in payload
        assert payload["msg_seq"] == 1

    def test_markdown_payload_with_reply(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        payload = adapter._build_send_payload(
            "c2c", "U123", "**bold**", "msg_abc", True
        )
        assert payload["markdown"] == {"content": "**bold**"}
        assert payload["msg_type"] == 2
        assert payload["msg_id"] == "msg_abc"
        assert isinstance(payload["msg_seq"], int)

    def test_truncation_at_max_length(self, monkeypatch):
        adapter = _make_adapter(monkeypatch)
        long_text = "x" * 10000
        payload = adapter._build_send_payload("c2c", "U123", long_text, None, False)
        assert len(payload["content"]) == adapter.MAX_MESSAGE_LENGTH


class TestQQBotAttachmentProcessing:
    """_process_attachments routes to the correct cache helper per MIME type."""

    def test_image_attachment_uses_image_cache(self, monkeypatch):
        import asyncio

        calls = []

        async def mock_cache_image(url, ext=None):
            calls.append(("image", ext))
            return "/tmp/cached_img.jpg"

        monkeypatch.setattr(
            "gateway.platforms.qqbot.cache_image_from_url",
            mock_cache_image,
        )

        class MockAsyncClient:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                pass

            async def get(self, url, timeout=None):
                class R:
                    content = b"fake_img"

                return R()

        import httpx

        original_client = httpx.AsyncClient
        httpx.AsyncClient = MockAsyncClient

        from gateway.platforms.qqbot import QQBotAdapter

        adapter = QQBotAdapter(
            PlatformConfig(enabled=True, extra={"app_id": "1", "client_secret": "s"})
        )

        try:
            attachments = [
                {"url": "https://example.com/photo.png", "content_type": "image/png"}
            ]
            media_urls, media_types = asyncio.get_event_loop().run_until_complete(
                adapter._process_attachments(attachments)
            )
            assert calls == [("image", ".jpg")]
            assert media_types == ["image/png"]
        finally:
            httpx.AsyncClient = original_client

    def test_audio_attachment_routes_correctly(self, monkeypatch):
        """Audio MIME routes to cache_audio_from_bytes (from base module)."""
        import asyncio
        import gateway.platforms.base as base_module

        calls = []

        def mock_audio_cache(data, ext=None):
            calls.append(("audio", ext))
            return "/tmp/cached.ogg"

        original_audio = base_module.cache_audio_from_bytes
        base_module.cache_audio_from_bytes = mock_audio_cache

        class MockAsyncClient:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                pass

            async def get(self, url, timeout=None):
                class R:
                    content = b"fake_audio"

                return R()

        import httpx

        original_client = httpx.AsyncClient
        httpx.AsyncClient = MockAsyncClient

        from gateway.platforms.qqbot import QQBotAdapter

        adapter = QQBotAdapter(
            PlatformConfig(enabled=True, extra={"app_id": "1", "client_secret": "s"})
        )

        try:
            attachments = [
                {"url": "https://example.com/voice.ogg", "content_type": "audio/ogg"}
            ]
            media_urls, media_types = asyncio.get_event_loop().run_until_complete(
                adapter._process_attachments(attachments)
            )
            assert calls == [("audio", ".ogg")]
            assert media_types == ["audio/ogg"]
        finally:
            base_module.cache_audio_from_bytes = original_audio
            httpx.AsyncClient = original_client

    def test_generic_attachment_routes_correctly(self, monkeypatch):
        """Non-image/audio MIME routes to cache_document_from_bytes (from base module)."""
        import asyncio
        import gateway.platforms.base as base_module

        calls = []

        def mock_doc_cache(data, filename=None):
            calls.append(("doc", filename))
            return "/tmp/cached.pdf"

        original_doc = base_module.cache_document_from_bytes
        base_module.cache_document_from_bytes = mock_doc_cache

        class MockAsyncClient:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                pass

            async def get(self, url, timeout=None):
                class R:
                    content = b"fake_pdf"

                return R()

        import httpx

        original_client = httpx.AsyncClient
        httpx.AsyncClient = MockAsyncClient

        from gateway.platforms.qqbot import QQBotAdapter

        adapter = QQBotAdapter(
            PlatformConfig(enabled=True, extra={"app_id": "1", "client_secret": "s"})
        )

        try:
            attachments = [
                {
                    "url": "https://example.com/report.pdf",
                    "content_type": "application/pdf",
                }
            ]
            media_urls, media_types = asyncio.get_event_loop().run_until_complete(
                adapter._process_attachments(attachments)
            )
            assert calls == [("doc", "report.pdf")]
            assert media_types == ["application/pdf"]
        finally:
            base_module.cache_document_from_bytes = original_doc
            httpx.AsyncClient = original_client


class TestQQBotToolsetIntegration:
    def test_toolset_exists(self):
        from toolsets import TOOLSETS

        assert "hermes-qqbot" in TOOLSETS

    def test_toolset_in_gateway_composite(self):
        from toolsets import TOOLSETS

        gateway = TOOLSETS["hermes-gateway"]
        assert "hermes-qqbot" in gateway["includes"]


class TestQQBotPromptHint:
    def test_platform_hint_exists(self):
        from agent.prompt_builder import PLATFORM_HINTS

        assert "qqbot" in PLATFORM_HINTS
        hint = PLATFORM_HINTS["qqbot"]
        assert "QQ" in hint


class TestQQBotSendImagePayload:
    """send_image builds media payloads with the correct shape."""

    def test_image_payload_shape(self, monkeypatch, tmp_path):
        adapter = _make_adapter(monkeypatch)
        import asyncio

        sent_payload = None

        async def mock_api_request(method, path, token, body=None, timeout=30):
            nonlocal sent_payload
            sent_payload = body
            return {"id": "new_msg_id"}

        async def mock_upload_media(
            token, target_type, target_id, file_type, file_data, fname
        ):
            return {"file_info": "file_info_abc123"}

        async def mock_get_valid_token():
            return "fake_token"

        adapter._api_request = mock_api_request
        adapter._upload_media = mock_upload_media
        adapter._get_valid_token = mock_get_valid_token
        adapter._ws = type("WS", (), {"ready": True})()
        adapter._running = True

        img_path = tmp_path / "image.jpg"
        img_path.write_bytes(b"\x89PNG\r\n\x1a\n")

        asyncio.get_event_loop().run_until_complete(
            adapter.send_image("c2c:U123", str(img_path), caption="look!")
        )
        assert sent_payload is not None
        assert sent_payload["media"] == {"file_info": "file_info_abc123"}
        assert sent_payload["msg_type"] == 7
        assert sent_payload["content"] == "look!"
        assert isinstance(sent_payload["msg_seq"], int)

    def test_image_payload_with_reply_includes_msg_seq(self, monkeypatch, tmp_path):
        """reply_to drives msg_seq derivation via getNextMsgSeq."""
        adapter = _make_adapter(monkeypatch)
        import asyncio

        sent_payload = None

        async def mock_api_request(method, path, token, body=None, timeout=30):
            nonlocal sent_payload
            sent_payload = body
            return {"id": "new_msg_id"}

        async def mock_upload_media(
            token, target_type, target_id, file_type, file_data, fname
        ):
            return {"file_info": "file_info_abc123"}

        async def mock_get_valid_token():
            return "fake_token"

        adapter._api_request = mock_api_request
        adapter._upload_media = mock_upload_media
        adapter._get_valid_token = mock_get_valid_token
        adapter._ws = type("WS", (), {"ready": True})()
        adapter._running = True

        img_path = tmp_path / "image.jpg"
        img_path.write_bytes(b"\x89PNG\r\n\x1a\n")

        asyncio.get_event_loop().run_until_complete(
            adapter.send_image(
                "c2c:U123", str(img_path), caption="look!", reply_to="inbound_msg_id"
            )
        )
        assert sent_payload is not None
        assert sent_payload["msg_id"] == "inbound_msg_id"
        assert isinstance(sent_payload["msg_seq"], int)


class TestQQBotSendDocumentPayload:
    """send_document builds media payloads with the correct shape (msg_type: 7 not 8)."""

    def test_document_payload_shape(self, monkeypatch, tmp_path):
        adapter = _make_adapter(monkeypatch)
        import asyncio

        sent_payload = None

        async def mock_api_request(method, path, token, body=None, timeout=30):
            nonlocal sent_payload
            sent_payload = body
            return {"id": "new_msg_id"}

        async def mock_upload_media(
            token, target_type, target_id, file_type, file_data, fname
        ):
            return {"file_info": "file_info_xyz789"}

        async def mock_get_valid_token():
            return "fake_token"

        adapter._api_request = mock_api_request
        adapter._upload_media = mock_upload_media
        adapter._get_valid_token = mock_get_valid_token
        adapter._ws = type("WS", (), {"ready": True})()
        adapter._running = True

        pdf_path = tmp_path / "report.pdf"
        pdf_path.write_bytes(b"fake pdf content")

        asyncio.get_event_loop().run_until_complete(
            adapter.send_document("c2c:U123", str(pdf_path), file_name="report.pdf")
        )
        assert sent_payload is not None
        assert sent_payload["media"] == {"file_info": "file_info_xyz789"}
        assert (
            sent_payload["msg_type"] == 7
        )  # not 8 — all uploaded media uses msg_type 7
        assert sent_payload["content"] == "📎 report.pdf"


class TestQQBotSendMessageToolIntegration:
    """_send_qqbot and _parse_target_ref handle all QQ target formats."""

    def test_qqbot_target_regex_matches_all_formats(self, monkeypatch):
        from tools.send_message_tool import _QQBOT_TARGET_RE

        assert _QQBOT_TARGET_RE.fullmatch("c2c:U123456")
        assert _QQBOT_TARGET_RE.fullmatch("dm:U123456")
        assert _QQBOT_TARGET_RE.fullmatch("group:G123456")
        assert _QQBOT_TARGET_RE.fullmatch("guild:C123456")

    def test_parse_target_ref_qqbot_dm(self, monkeypatch):
        from tools.send_message_tool import _parse_target_ref

        result = _parse_target_ref("qqbot", "dm:U123456")
        assert result[0] == "dm:U123456"  # raw form, adapter normalizes dm→c2c
        assert result[2] is True  # is_explicit

    def test_parse_target_ref_qqbot_c2c(self, monkeypatch):
        from tools.send_message_tool import _parse_target_ref

        result = _parse_target_ref("qqbot", "c2c:U123456")
        assert result[0] == "c2c:U123456"
        assert result[2] is True

    def test_parse_target_ref_qqbot_group(self, monkeypatch):
        from tools.send_message_tool import _parse_target_ref

        result = _parse_target_ref("qqbot", "group:G123456")
        assert result[0] == "group:G123456"
        assert result[2] is True

    def test_parse_target_ref_qqbot_guild(self, monkeypatch):
        from tools.send_message_tool import _parse_target_ref

        result = _parse_target_ref("qqbot", "guild:C123456")
        assert result[0] == "guild:C123456"
        assert result[2] is True

    def test_parse_target_ref_qqbot_unrecognized(self, monkeypatch):
        from tools.send_message_tool import _parse_target_ref

        result = _parse_target_ref("qqbot", "unknown:XYZ")
        # unrecognized format → returns None, None, False
        assert result == (None, None, False)

    def test_platform_enum_is_valid(self, monkeypatch):
        assert Platform.QQBOT.value == "qqbot"
        assert isinstance(Platform.QQBOT.value, str)
