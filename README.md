# rusty-optimized

`rusty-optimized` is a Rust LSP multiplexer for `rust-analyzer`.

It runs one shared `rust-analyzer` daemon and lets multiple clients (for example VS Code and OpenCode) connect through a lightweight proxy process, so you do not spawn one analyzer per tool.

## Build

```bash
cargo build --release
```

Binary path:

```text
target/release/rusty-optimized
```

## How it works

- `rusty-optimized client` talks LSP over stdio and forwards messages to a Unix socket.
- If the daemon is not running, client mode autostarts `rusty-optimized daemon`.
- Daemon mode starts one `rust-analyzer` process and multiplexes requests/responses.

Default socket:

- `$XDG_RUNTIME_DIR/rusty-optimized.sock` when `XDG_RUNTIME_DIR` is set
- `/tmp/rusty-optimized.sock` otherwise

## Use in editors/tools

Point every tool that would normally run `rust-analyzer` to:

```text
rusty-optimized client
```

Optional args:

- `--socket /custom/path.sock`
- `--rust-analyzer /path/to/rust-analyzer`
- `--no-autostart` (fail if daemon is not already running)

## Notes

- This is Linux/Unix socket based (`tokio::net::UnixStream`).
- Server-initiated requests from `rust-analyzer` are routed to the current primary client.
- Notifications from `rust-analyzer` are broadcast to initialized clients.
