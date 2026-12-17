# ztgmcp

Ultra-lean native Rust Telegram MTProto [Model Context Protocol (MCP)](https://modelcontextprotocol.io/) server built on [`grammers-client`](https://crates.io/crates/grammers-client) and single-threaded `tokio`.

Designed as a drop-in, zero-relogin replacement for Python `telegram-mcp` (~10–15 MB RSS vs. ~195 MB) with native Telethon `StringSession` v1 import and static ARM64 musl cross-compilation via `zig cc`.

## Features

- **Zero-relogin Telethon `StringSession` v1 import** — reads `TELEGRAM_SESSION_STRING` (IPv4 263-byte and IPv6 275-byte formats, padded or unpadded URL-safe base64) directly into a grammers `Session`.
- **Multi-account support** — add `TELEGRAM_SESSION_STRING_<LABEL>` environment variables and pass `account: "<label>"` to any tool.
- **Full 122-tool MCP catalog** — contacts, chats, messages, groups/channels/forums, media/stickers/GIFs, profile/privacy/bots, dialog folders, and event-driven message waits.
- **Streamable HTTP & stdio transports** — supports MCP `2025-03-26` JSON-RPC 2.0 over `POST /mcp` (with optional SSE response framing and `GET /healthz`) or newline-delimited `stdio`.
- **Tiny static binary** — compiles to a self-contained static `aarch64-unknown-linux-musl` binary with `opt-level = "z"`, LTO, and `tokio` `current_thread`.

## Configuration

| Environment Variable | Description | Default |
|---|---|---|
| `TELEGRAM_API_ID` | Telegram API ID (required) | — |
| `TELEGRAM_API_HASH` | Telegram API hash | `""` |
| `TELEGRAM_SESSION_STRING` | Telethon v1 StringSession for the `"default"` account | — |
| `TELEGRAM_SESSION_STRING_<LABEL>` | Additional named accounts (lowercased `<label>`) | — |
| `TELEGRAM_SESSION_FILE` | Optional JSON file path for persistent session cache | — |
| `MCP_TRANSPORT` | `stdio`, `http`, or `sse` | `stdio` |
| `MCP_HOST` | HTTP bind address | `127.0.0.1` |
| `MCP_PORT` | HTTP bind port | `8765` |

### CLI Usage

Positional arguments and `--allowed-root` flags restrict local file uploads and downloads to approved directories:

```bash
# Streamable HTTP mode
MCP_TRANSPORT=http MCP_HOST=127.0.0.1 MCP_PORT=8765 \
TELEGRAM_API_ID=123456 TELEGRAM_SESSION_STRING="1..." \
ztgmcp /var/lib/ztgmcp/media

# stdio mode (default)
TELEGRAM_API_ID=123456 TELEGRAM_SESSION_STRING="1..." \
ztgmcp --allowed-root /srv/attachments
```

## Building

### Native build & tests

```bash
cargo test
cargo build --release
```

### Static ARM64 Linux (musl via `zig cc`)

Requires `zig` and the Rust `aarch64-unknown-linux-musl` target:

```bash
rustup target add aarch64-unknown-linux-musl
./scripts/build-arm64.sh
```

## Systemd Deployment

See [`deploy/systemd/ztgmcp.service`](deploy/systemd/ztgmcp.service) for a hardened systemd unit with `MemoryMax=64M`.

## License

MIT — see [`LICENSE`](LICENSE).
