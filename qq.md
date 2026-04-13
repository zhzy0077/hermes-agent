# Hermes QQ Bot Integration Plan

## Summary
Implement QQ support in Hermes as a built-in gateway platform adapter for Tencent's official QQ Bot API. Use `../openclaw/extensions/qqbot` as the protocol and behavior reference, but map it onto Hermes' existing Python gateway architecture rather than trying to reproduce OpenClaw's external plugin runtime.

This v1 should deliver stable core messaging only:
- inbound text plus basic attachments
- outbound text plus basic media and file sends
- gateway auth, allowlist, home-channel delivery, setup and status surfaces
- `send_message` and cron integration
- tests for config, adapter behavior, and routing

Explicitly defer OpenClaw-specific extras such as plugin setup contracts, plugin-local slash commands, proactive flows, quote/ref-index replay, and full voice/TTS/STT parity.

Critical QQ-specific constraints to honor in the design:
- outbound routing must preserve chat type because C2C, group, and guild/channel use different APIs
- media send flows are two-step uploads, not single message attachments
- passive replies should include the triggering `msg_id` whenever Hermes has reply context
- access tokens expire and require refresh during long-lived gateway sessions

## Implementation Changes
### 1. Gateway platform wiring
- Add `Platform.QQBOT = "qqbot"` in `gateway/config.py`.
- Treat QQ as an `extra`-configured platform, not a token-based one.
- Extend `GatewayConfig.get_connected_platforms()` and `_apply_env_overrides()` to recognize QQ when both `app_id` and `client_secret` are present.
- Add QQ to `gateway/run.py`:
  - `_create_adapter()`
  - authorization env maps in `_is_user_authorized()`
  - any platform-name enumerations that affect routing, status, or debug output
- Add a QQ platform hint in `agent/prompt_builder.py` so the agent knows QQ formatting and media constraints.

### 2. QQ adapter
- Create `gateway/platforms/qqbot.py` implementing `BasePlatformAdapter`.
- Base the runtime on OpenClaw's `api.ts` and `gateway.ts` split:
  - app token bootstrap from `app_id` and `client_secret`
  - background token refresh for the 2-hour access token lifecycle, or equivalent lazy refresh on expiry/401
  - gateway URL fetch
  - WebSocket connection with heartbeat, reconnect backoff, and session resume where practical
- Normalize inbound official QQ events into Hermes `MessageEvent` for:
  - C2C/DM
  - group
  - guild/channel, if the API surface is stable enough to support in Hermes v1
- Parse inbound attachments and cache them via Hermes' existing media and document cache helpers.
- Track enough per-message reply context to construct passive replies. When Hermes is replying directly to an inbound QQ event, outbound payloads should include the triggering `msg_id`; proactive sends without a triggering `msg_id` should be treated as a separate, rate-limited path.
- Implement outbound methods:
  - `send()`
  - `send_image()` / `send_image_file()`
  - `send_document()`
  - optional `send_voice()` only if QQ's required format is straightforward; otherwise defer
- Treat media sends as a QQ-specific two-step flow:
  - first upload the file or source URL to the target-specific file endpoint
  - then send a message payload containing the returned `file_info`
- Keep target-type-aware outbound routing inside the adapter so C2C, group, and guild/channel sends resolve to the correct QQ endpoint family.
- Use scoped locks keyed by QQ AppID so two Hermes profiles cannot bind the same bot simultaneously.
- Keep markdown support configurable in `config.extra`, defaulting conservatively if QQ rendering is inconsistent.

### 3. Session and identity handling
- Reuse existing `SessionSource` fields unless QQ exposes a concrete identity requirement that cannot fit `chat_id`, `user_id`, `thread_id`, `chat_id_alt`, or `user_id_alt`.
- Preserve stable session identity across DM, group, and channel contexts so Hermes' group isolation rules continue to work.
- Store typed QQ conversation identifiers so outbound routing is unambiguous. The normalized identity format should be:
  - `c2c:<openid>`
  - `group:<group_openid or group_id>`
  - `guild:<channel_id>` or equivalent guild/channel-qualified form if guild routing needs both IDs
- Ensure the adapter records this typed routing identity in `SessionSource.chat_id` or `chat_id_alt`, and preserves the raw platform IDs needed for API calls.
- Add QQ to `_PII_SAFE_PLATFORMS` in `gateway/session.py` if QQ IDs do not need to remain raw for mentions or command semantics.
- Do not add OpenClaw-style session-store or ref-index machinery in v1 unless a concrete Hermes feature is blocked without it.

### 4. Config, CLI, and setup surfaces
- Add env metadata in `hermes_cli/config.py` for:
  - `QQBOT_APP_ID`
  - `QQBOT_CLIENT_SECRET`
  - `QQBOT_ALLOWED_USERS`
  - `QQBOT_ALLOW_ALL_USERS`
  - `QQBOT_HOME_CHANNEL`
  - `QQBOT_HOME_CHANNEL_NAME`
  - optional `QQBOT_MARKDOWN_SUPPORT`
- Extend `hermes setup gateway` in `hermes_cli/gateway.py` with a QQ entry and custom setup flow:
  - prompt for AppID and AppSecret
  - optional bootstrap connectivity check and token test
  - allowlist or open-access policy
  - optional home channel
- Reuse Hermes' existing per-platform auth convention rather than inventing a QQ-specific policy parser:
  - `QQBOT_ALLOWED_USERS` for allowlists
  - `QQBOT_ALLOW_ALL_USERS` for explicit open access
  - existing global gateway auth behavior remains unchanged
- Update configured-platform detection and status displays in:
  - `cli.py`
  - `hermes_cli/status.py`
  - `hermes_cli/setup.py`
  - `hermes_cli/tools_config.py` only if platform detection there affects toolset behavior
- Add `hermes-qqbot` to `toolsets.py` and include it in the gateway composite.

### 5. Delivery and tooling integration
- Add `qqbot` to `tools/send_message_tool.py`:
  - target parsing
  - platform map
  - one-shot send helper for use outside the live gateway
- Add QQ to cron delivery plumbing:
  - `cron/scheduler.py`
  - `tools/cronjob_tools.py` deliver docs and schema text
- Add QQ to any platform directory, status, or help code that enumerates supported delivery targets.
- Use typed QQ targets so outbound sends are not ambiguous:
  - `qqbot` for the configured home channel
  - `qqbot:c2c:<openid>`
  - `qqbot:group:<group_openid-or-group_id>`
  - `qqbot:guild:<channel_id>` or a guild-qualified variant if the send path requires both guild and channel identifiers
- The adapter and directory code should normalize inbound QQ sessions into the same typed target format so `send_message`, cron delivery, and home-channel routing are symmetric.

## Public Interfaces and Config
- New platform key: `qqbot`
- Preferred config shape:
  - `platforms.qqbot.enabled`
  - `platforms.qqbot.home_channel`
  - `platforms.qqbot.extra.app_id`
  - `platforms.qqbot.extra.client_secret`
  - `platforms.qqbot.extra.markdown_support`
- New env vars:
  - `QQBOT_APP_ID`
  - `QQBOT_CLIENT_SECRET`
  - `QQBOT_ALLOWED_USERS`
  - `QQBOT_ALLOW_ALL_USERS`
  - `QQBOT_HOME_CHANNEL`
  - `QQBOT_HOME_CHANNEL_NAME`
  - optional `QQBOT_MARKDOWN_SUPPORT`
- New delivery target shape:
  - `qqbot`
  - `qqbot:c2c:<id>`
  - `qqbot:group:<id>`
  - `qqbot:guild:<id>` or a stricter guild-qualified form if required by the final adapter

## Test Plan
- Config tests:
  - env vars populate `GatewayConfig` correctly
  - YAML `platforms.qqbot` merges correctly with legacy and default config
  - QQ is considered connected only when required credentials are present
- Adapter tests:
  - token bootstrap and refresh behavior
  - WebSocket reconnect/backoff and clean shutdown
  - DM, group, and channel event normalization
  - typed target normalization for C2C, group, and guild/channel identities
  - self-message filtering
  - inbound attachment caching
  - passive reply payload construction with `msg_id`
  - proactive send fallback when `msg_id` is absent
  - outbound text payload generation
  - two-step outbound media or file upload flow
- Gateway integration tests:
  - `_create_adapter()` builds the QQ adapter when configured
  - authorization honors `QQBOT_ALLOWED_USERS` and `QQBOT_ALLOW_ALL_USERS`
  - home-channel delivery resolves `qqbot`
  - `send_message` and cron targets parse `qqbot:c2c:*` / `qqbot:group:*` / `qqbot:guild:*`
- Tooling tests:
  - `send_message` accepts `qqbot`
  - cron delivery resolves `qqbot`
- CLI and setup tests:
  - QQ appears in setup, status, and configured-platform summaries
  - failed connectivity check does not prevent saving credentials if the user chooses to continue

## Assumptions
- Hermes is not adding a generic external channel plugin system in this work; QQ will be a first-class built-in platform.
- The reference implementation is OpenClaw's official QQ Bot extension, not a personal-account bridge.
- Guild and channel support is included only if the official API surface is stable enough to fit Hermes without disproportionate complexity; DM and group support are the minimum required v1 surfaces.
- Voice/STT/TTS, slash-command parity, proactive messages, and quote/ref-index replay remain out of scope for v1.
