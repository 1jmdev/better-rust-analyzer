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


## Guide

### VS Code (rust-analyzer extension) setup
1. Build your binary:
cargo build --release
2. In VS Code settings JSON (Ctrl+Shift+P -> “Preferences: Open Settings (JSON)”), set:
```json
{
  "rust-analyzer.server.path": "path/to/project/target/release/rusty-optimized"
}
```
3. Restart VS Code (or run “Developer: Reload Window”).


### Make rust-analyzer command point to your proxy (for other apps too)
Use a PATH shim (best approach), not just shell alias.
1. Create shim:
```bash
mkdir -p ~/.local/bin
cat > ~/.local/bin/rust-analyzer <<'EOF'
#!/usr/bin/env bash
exec path/to/project/target/release/rusty-optimized client "$@"
EOF
chmod +x ~/.local/bin/rust-analyzer
```
2. Ensure ~/.local/bin is before system paths in your shell rc (~/.bashrc / ~/.zshrc):
```bash
export PATH="$HOME/.local/bin:$PATH"
```
3. Reload shell:
```bash
source ~/.bashrc
```
4. Verify:
```bash
which rust-analyzer
```
It should print ~/.local/bin/rust-analyzer.

## Notes

- This is Linux/Unix socket based (`tokio::net::UnixStream`).
- Server-initiated requests from `rust-analyzer` are routed to the current primary client.
- Notifications from `rust-analyzer` are broadcast to initialized clients.
