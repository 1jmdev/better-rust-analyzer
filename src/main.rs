use std::collections::{HashMap, HashSet};
use std::env;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::process::Command;
use tokio::sync::{Mutex, mpsc};
use tokio::time::{Duration, sleep};

type ClientId = u64;

#[derive(Clone, Debug)]
struct Config {
    socket: PathBuf,
    rust_analyzer: String,
    autostart: bool,
}

#[derive(Debug)]
enum Mode {
    Daemon(Config),
    Client(Config),
}

#[derive(Debug)]
enum PendingRequestKind {
    Initialize,
    Normal,
}

#[derive(Debug)]
struct PendingRequest {
    client_id: ClientId,
    original_id: Value,
    kind: PendingRequestKind,
}

#[derive(Debug)]
struct ClientHandle {
    sender: mpsc::UnboundedSender<Vec<u8>>,
    initialized: bool,
}

#[derive(Debug)]
struct SharedState {
    clients: HashMap<ClientId, ClientHandle>,
    next_client_id: ClientId,
    primary_client: Option<ClientId>,
    initialize_result: Option<Value>,
    initialize_waiters: Vec<(ClientId, Value, Vec<Value>)>,
    pending_requests: HashMap<i64, PendingRequest>,
    next_proxy_request_id: i64,
    next_client_request_id: i64,
    server_request_routes: HashMap<(ClientId, i64), Value>,
    shutdown_clients: HashSet<ClientId>,
    known_workspace_uris: HashSet<String>,
}

impl SharedState {
    fn new() -> Self {
        Self {
            clients: HashMap::new(),
            next_client_id: 1,
            primary_client: None,
            initialize_result: None,
            initialize_waiters: Vec::new(),
            pending_requests: HashMap::new(),
            next_proxy_request_id: 1,
            next_client_request_id: 1,
            server_request_routes: HashMap::new(),
            shutdown_clients: HashSet::new(),
            known_workspace_uris: HashSet::new(),
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let mode = parse_args()?;
    match mode {
        Mode::Daemon(config) => run_daemon(config).await,
        Mode::Client(config) => run_client(config).await,
    }
}

fn parse_args() -> Result<Mode> {
    let mut raw_args: Vec<String> = env::args().skip(1).collect();

    if raw_args.iter().any(|arg| arg == "-h" || arg == "--help") {
        print_help();
        std::process::exit(0);
    }

    if raw_args.iter().any(|arg| arg == "-V" || arg == "--version") {
        println!("rusty-optimized {}", env!("CARGO_PKG_VERSION"));
        std::process::exit(0);
    }

    let mut mode = "client".to_string();

    if let Some(first) = raw_args.first()
        && !first.starts_with('-')
    {
        mode = first.clone();
        raw_args.remove(0);
    }

    let mut socket = default_socket_path();
    let mut rust_analyzer = "rust-analyzer".to_string();
    let mut autostart = true;

    let mut i = 0;
    while i < raw_args.len() {
        match raw_args[i].as_str() {
            "--socket" => {
                i += 1;
                let value = raw_args
                    .get(i)
                    .ok_or_else(|| anyhow!("missing value for --socket"))?;
                socket = PathBuf::from(value);
            }
            "--rust-analyzer" => {
                i += 1;
                let value = raw_args
                    .get(i)
                    .ok_or_else(|| anyhow!("missing value for --rust-analyzer"))?;
                rust_analyzer = value.clone();
            }
            "--no-autostart" => autostart = false,
            other => {
                if mode == "daemon" {
                    bail!("unknown argument: {other}");
                }
            }
        }
        i += 1;
    }

    let config = Config {
        socket,
        rust_analyzer,
        autostart,
    };

    match mode.as_str() {
        "daemon" => Ok(Mode::Daemon(config)),
        "client" => Ok(Mode::Client(config)),
        _ => bail!("unknown mode '{mode}', expected 'daemon' or 'client'"),
    }
}

fn default_socket_path() -> PathBuf {
    if let Ok(runtime) = env::var("XDG_RUNTIME_DIR") {
        return Path::new(&runtime).join("rusty-optimized.sock");
    }
    PathBuf::from("/tmp/rusty-optimized.sock")
}

fn print_help() {
    println!(
        "rusty-optimized {version}\n\nUSAGE:\n    rusty-optimized [client|daemon] [OPTIONS]\n\nOPTIONS:\n    --socket <PATH>              Unix socket path\n    --rust-analyzer <PATH>       rust-analyzer binary path\n    --no-autostart               Client mode: do not auto-launch daemon\n    -h, --help                   Print help\n    -V, --version                Print version",
        version = env!("CARGO_PKG_VERSION")
    );
}

async fn run_daemon(config: Config) -> Result<()> {
    if config.socket.exists() {
        if UnixStream::connect(&config.socket).await.is_ok() {
            bail!(
                "daemon is already running at {}",
                config.socket.display()
            );
        }
        std::fs::remove_file(&config.socket)
            .with_context(|| format!("failed to remove stale socket at {}", config.socket.display()))?;
    }

    let listener = UnixListener::bind(&config.socket)
        .with_context(|| format!("failed to bind socket {}", config.socket.display()))?;

    let mut child = Command::new(&config.rust_analyzer)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .with_context(|| format!("failed to spawn {}", config.rust_analyzer))?;

    let ra_stdin = child
        .stdin
        .take()
        .ok_or_else(|| anyhow!("failed to capture rust-analyzer stdin"))?;
    let ra_stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("failed to capture rust-analyzer stdout"))?;

    let (ra_tx, mut ra_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let state = Arc::new(Mutex::new(SharedState::new()));

    tokio::spawn(async move {
        let mut writer = ra_stdin;
        while let Some(payload) = ra_rx.recv().await {
            if write_message(&mut writer, &payload).await.is_err() {
                break;
            }
        }
    });

    let read_state = Arc::clone(&state);
    let read_tx = ra_tx.clone();
    tokio::spawn(async move {
        let mut reader = BufReader::new(ra_stdout);
        loop {
            let payload = match read_message(&mut reader).await {
                Ok(Some(payload)) => payload,
                Ok(None) => break,
                Err(_) => break,
            };

            if handle_ra_message(&read_state, &read_tx, payload).await.is_err() {
                break;
            }
        }
    });

    loop {
        let (stream, _) = listener.accept().await.context("failed to accept client")?;
        let client_id = {
            let mut guard = state.lock().await;
            let id = guard.next_client_id;
            guard.next_client_id += 1;
            id
        };
        let accept_state = Arc::clone(&state);
        let accept_tx = ra_tx.clone();
        tokio::spawn(async move {
            if let Err(error) = run_client_connection(client_id, stream, accept_state, accept_tx).await {
                eprintln!("client {client_id} failed: {error:#}");
            }
        });
    }
}

async fn run_client(config: Config) -> Result<()> {
    let stream = connect_client(&config).await?;
    let (read_half, mut write_half) = stream.into_split();
    let mut socket_reader = BufReader::new(read_half);

    let stdin = tokio::io::stdin();
    let stdout = tokio::io::stdout();
    let mut stdin_reader = BufReader::new(stdin);
    let mut stdout_writer = stdout;

    let mut to_socket = tokio::spawn(async move {
        loop {
            let payload = match read_message(&mut stdin_reader).await {
                Ok(Some(payload)) => payload,
                Ok(None) => break,
                Err(error) => return Err(error),
            };
            write_message(&mut write_half, &payload).await?;
        }
        Ok::<(), anyhow::Error>(())
    });

    let mut from_socket = tokio::spawn(async move {
        loop {
            let payload = match read_message(&mut socket_reader).await {
                Ok(Some(payload)) => payload,
                Ok(None) => break,
                Err(error) => return Err(error),
            };
            write_message(&mut stdout_writer, &payload).await?;
        }
        Ok::<(), anyhow::Error>(())
    });

    tokio::select! {
        result = &mut to_socket => {
            from_socket.abort();
            result.context("client writer task failed")??;
        }
        result = &mut from_socket => {
            to_socket.abort();
            result.context("client reader task failed")??;
        }
    }

    Ok(())
}

async fn connect_client(config: &Config) -> Result<UnixStream> {
    if let Ok(stream) = UnixStream::connect(&config.socket).await {
        return Ok(stream);
    }

    if !config.autostart {
        bail!(
            "failed to connect to daemon at {}, and autostart is disabled",
            config.socket.display()
        );
    }

    start_daemon_process(config)?;

    for _ in 0..40 {
        if let Ok(stream) = UnixStream::connect(&config.socket).await {
            return Ok(stream);
        }
        sleep(Duration::from_millis(100)).await;
    }

    bail!(
        "daemon did not start in time at {}",
        config.socket.display()
    )
}

fn start_daemon_process(config: &Config) -> Result<()> {
    let executable = env::current_exe().context("failed to find current executable")?;
    let _child = Command::new(executable)
        .arg("daemon")
        .arg("--socket")
        .arg(config.socket.as_os_str())
        .arg("--rust-analyzer")
        .arg(&config.rust_analyzer)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .context("failed to spawn daemon process")?;
    Ok(())
}

async fn run_client_connection(
    client_id: ClientId,
    stream: UnixStream,
    state: Arc<Mutex<SharedState>>,
    ra_tx: mpsc::UnboundedSender<Vec<u8>>,
) -> Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let (client_tx, mut client_rx) = mpsc::unbounded_channel::<Vec<u8>>();

    {
        let mut guard = state.lock().await;
        guard.clients.insert(
            client_id,
            ClientHandle {
                sender: client_tx,
                initialized: false,
            },
        );
    }

    let writer = tokio::spawn(async move {
        while let Some(payload) = client_rx.recv().await {
            if write_message(&mut write_half, &payload).await.is_err() {
                break;
            }
        }
    });

    let mut reader = BufReader::new(read_half);
    loop {
        let payload = match read_message(&mut reader).await {
            Ok(Some(payload)) => payload,
            Ok(None) => break,
            Err(error) => return Err(error).context("failed while reading client message"),
        };
        handle_client_message(client_id, &state, &ra_tx, payload).await?;
    }

    {
        let mut guard = state.lock().await;
        guard.clients.remove(&client_id);
        guard.shutdown_clients.remove(&client_id);
        if guard.primary_client == Some(client_id) {
            guard.primary_client = guard.clients.keys().next().copied();
        }
    }

    writer.abort();
    Ok(())
}

async fn handle_client_message(
    client_id: ClientId,
    state: &Arc<Mutex<SharedState>>,
    ra_tx: &mpsc::UnboundedSender<Vec<u8>>,
    payload: Vec<u8>,
) -> Result<()> {
    let mut message: Value = serde_json::from_slice(&payload).context("invalid client JSON")?;
    let object = message
        .as_object_mut()
        .ok_or_else(|| anyhow!("expected JSON object"))?;

    let method = object
        .get("method")
        .and_then(Value::as_str)
        .map(str::to_string);
    let has_id = object.contains_key("id");

    if let Some(method_name) = method {
        if has_id {
            match method_name.as_str() {
                "initialize" => {
                    handle_initialize_request(client_id, message, state, ra_tx).await?;
                    return Ok(());
                }
                "shutdown" => {
                    {
                        let mut guard = state.lock().await;
                        guard.shutdown_clients.insert(client_id);
                    }
                    send_to_client(
                        state,
                        client_id,
                        json!({"jsonrpc": "2.0", "id": object["id"].clone(), "result": null}),
                    )
                    .await;
                    return Ok(());
                }
                _ => {}
            }

            let original_id = object
                .get("id")
                .cloned()
                .ok_or_else(|| anyhow!("missing id"))?;
            let proxy_id = {
                let mut guard = state.lock().await;
                let id = guard.next_proxy_request_id;
                guard.next_proxy_request_id += 1;
                guard.pending_requests.insert(
                    id,
                    PendingRequest {
                        client_id,
                        original_id,
                        kind: PendingRequestKind::Normal,
                    },
                );
                id
            };
            object.insert("id".to_string(), json!(proxy_id));
            forward_to_ra(ra_tx, message)?;
            return Ok(());
        }

        match method_name.as_str() {
            "initialized" => {
                let should_forward = {
                    let mut guard = state.lock().await;
                    if let Some(client) = guard.clients.get_mut(&client_id) {
                        client.initialized = true;
                    }
                    guard.primary_client == Some(client_id)
                };
                if should_forward {
                    forward_to_ra(ra_tx, message)?;
                }
                return Ok(());
            }
            "exit" => return Ok(()),
            _ => {
                forward_to_ra(ra_tx, message)?;
                return Ok(());
            }
        }
    }

    if has_id {
        let client_response_id = object
            .get("id")
            .and_then(Value::as_i64)
            .ok_or_else(|| anyhow!("expected numeric response id"))?;
        let original_id = {
            let mut guard = state.lock().await;
            guard.server_request_routes.remove(&(client_id, client_response_id))
        };
        if let Some(real_id) = original_id {
            object.insert("id".to_string(), real_id);
            forward_to_ra(ra_tx, message)?;
        }
    }

    Ok(())
}

async fn handle_initialize_request(
    client_id: ClientId,
    mut message: Value,
    state: &Arc<Mutex<SharedState>>,
    ra_tx: &mpsc::UnboundedSender<Vec<u8>>,
) -> Result<()> {
    let requested_workspaces = extract_workspace_folders(&message);
    let object = message
        .as_object_mut()
        .ok_or_else(|| anyhow!("expected object message"))?;
    let request_id = object
        .get("id")
        .cloned()
        .ok_or_else(|| anyhow!("initialize request without id"))?;

    let mut maybe_forward_id = None;
    let mut immediate_reply = None;
    let mut workspaces_to_add = Vec::new();

    {
        let mut guard = state.lock().await;
        if let Some(client) = guard.clients.get_mut(&client_id) {
            client.initialized = false;
        }

        if guard.primary_client.is_none() {
            guard.primary_client = Some(client_id);
        }

        if guard.primary_client == Some(client_id) && guard.initialize_result.is_none() {
            let proxy_id = guard.next_proxy_request_id;
            guard.next_proxy_request_id += 1;
            guard.pending_requests.insert(
                proxy_id,
                PendingRequest {
                    client_id,
                    original_id: request_id,
                    kind: PendingRequestKind::Initialize,
                },
            );
            for folder in &requested_workspaces {
                if let Some(uri) = folder.get("uri").and_then(Value::as_str) {
                    guard.known_workspace_uris.insert(uri.to_string());
                }
            }
            maybe_forward_id = Some(proxy_id);
        } else if let Some(result) = guard.initialize_result.clone() {
            immediate_reply = Some(json!({
                "jsonrpc": "2.0",
                "id": request_id,
                "result": result,
            }));
            for folder in &requested_workspaces {
                if let Some(uri) = folder.get("uri").and_then(Value::as_str)
                    && !guard.known_workspace_uris.contains(uri)
                {
                    guard.known_workspace_uris.insert(uri.to_string());
                    workspaces_to_add.push(folder.clone());
                }
            }
            if let Some(client) = guard.clients.get_mut(&client_id) {
                client.initialized = true;
            }
        } else {
            guard
                .initialize_waiters
                .push((client_id, request_id, requested_workspaces));
        }
    }

    if !workspaces_to_add.is_empty() {
        forward_to_ra(
            ra_tx,
            json!({
                "jsonrpc": "2.0",
                "method": "workspace/didChangeWorkspaceFolders",
                "params": {
                    "event": {
                        "added": workspaces_to_add,
                        "removed": [],
                    }
                }
            }),
        )?;
    }

    if let Some(reply) = immediate_reply {
        send_to_client(state, client_id, reply).await;
        return Ok(());
    }

    if let Some(proxy_id) = maybe_forward_id {
        object.insert("id".to_string(), json!(proxy_id));
        forward_to_ra(ra_tx, message)?;
    }

    Ok(())
}

fn extract_workspace_folders(message: &Value) -> Vec<Value> {
    let params = message.get("params").and_then(Value::as_object);
    let Some(params) = params else {
        return Vec::new();
    };

    if let Some(folders) = params.get("workspaceFolders").and_then(Value::as_array) {
        return folders
            .iter()
            .filter_map(|folder| {
                let uri = folder.get("uri")?.as_str()?;
                let name = folder
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .unwrap_or_else(|| workspace_name_from_uri(uri));
                Some(json!({"uri": uri, "name": name}))
            })
            .collect();
    }

    if let Some(root_uri) = params.get("rootUri").and_then(Value::as_str) {
        return vec![json!({
            "uri": root_uri,
            "name": workspace_name_from_uri(root_uri),
        })];
    }

    if let Some(root_path) = params.get("rootPath").and_then(Value::as_str) {
        let uri = if root_path.starts_with("file://") {
            root_path.to_string()
        } else {
            format!("file://{root_path}")
        };
        return vec![json!({
            "uri": uri,
            "name": workspace_name_from_path(root_path),
        })];
    }

    Vec::new()
}

fn workspace_name_from_uri(uri: &str) -> String {
    uri.rsplit('/').next().unwrap_or("workspace").to_string()
}

fn workspace_name_from_path(path: &str) -> String {
    Path::new(path)
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("workspace")
        .to_string()
}

async fn handle_ra_message(
    state: &Arc<Mutex<SharedState>>,
    ra_tx: &mpsc::UnboundedSender<Vec<u8>>,
    payload: Vec<u8>,
) -> Result<()> {
    let mut message: Value = serde_json::from_slice(&payload).context("invalid rust-analyzer JSON")?;
    let object = message
        .as_object_mut()
        .ok_or_else(|| anyhow!("expected object message"))?;

    let method = object
        .get("method")
        .and_then(Value::as_str)
        .map(str::to_string);
    let has_id = object.contains_key("id");

    if let Some(_method_name) = method {
        if has_id {
            let target = {
                let guard = state.lock().await;
                guard
                    .primary_client
                    .or_else(|| guard.clients.keys().next().copied())
            };
            if let Some(target_client) = target {
                let original_id = object
                    .get("id")
                    .cloned()
                    .ok_or_else(|| anyhow!("missing rust-analyzer request id"))?;
                let rewritten_id = {
                    let mut guard = state.lock().await;
                    let id = guard.next_client_request_id;
                    guard.next_client_request_id += 1;
                    guard
                        .server_request_routes
                        .insert((target_client, id), original_id);
                    id
                };
                object.insert("id".to_string(), json!(rewritten_id));
                send_to_client(state, target_client, message).await;
            }
            return Ok(());
        }

        let recipients: Vec<ClientId> = {
            let guard = state.lock().await;
            guard
                .clients
                .iter()
                .filter_map(|(id, client)| client.initialized.then_some(*id))
                .collect()
        };
        for client_id in recipients {
            send_to_client(state, client_id, message.clone()).await;
        }
        return Ok(());
    }

    if has_id {
        let response_id = object
            .get("id")
            .and_then(Value::as_i64)
            .ok_or_else(|| anyhow!("expected numeric rust-analyzer response id"))?;
        let pending = {
            let mut guard = state.lock().await;
            guard.pending_requests.remove(&response_id)
        };

        if let Some(route) = pending {
            object.insert("id".to_string(), route.original_id.clone());
            send_to_client(state, route.client_id, message.clone()).await;

            if matches!(route.kind, PendingRequestKind::Initialize) {
                let result = message.get("result").cloned();
                let waiters = {
                    let mut guard = state.lock().await;
                    if let Some(value) = result {
                        guard.initialize_result = Some(value);
                    }
                    if let Some(client) = guard.clients.get_mut(&route.client_id) {
                        client.initialized = true;
                    }
                    std::mem::take(&mut guard.initialize_waiters)
                };
                for (client_id, original_id, requested_workspaces) in waiters {
                    let mut workspaces_to_add = Vec::new();
                    {
                        let mut guard = state.lock().await;
                        for folder in &requested_workspaces {
                            if let Some(uri) = folder.get("uri").and_then(Value::as_str)
                                && !guard.known_workspace_uris.contains(uri)
                            {
                                guard.known_workspace_uris.insert(uri.to_string());
                                workspaces_to_add.push(folder.clone());
                            }
                        }
                    }

                    if !workspaces_to_add.is_empty() {
                        forward_to_ra(
                            ra_tx,
                            json!({
                                "jsonrpc": "2.0",
                                "method": "workspace/didChangeWorkspaceFolders",
                                "params": {
                                    "event": {
                                        "added": workspaces_to_add,
                                        "removed": [],
                                    }
                                }
                            }),
                        )?;
                    }

                    let mut mirrored = message.clone();
                    if let Some(mirrored_obj) = mirrored.as_object_mut() {
                        mirrored_obj.insert("id".to_string(), original_id);
                    }
                    send_to_client(state, client_id, mirrored).await;
                    let mut guard = state.lock().await;
                    if let Some(client) = guard.clients.get_mut(&client_id) {
                        client.initialized = true;
                    }
                }
            }
        }
        return Ok(());
    }

    // Keep channel used in case we need backpressure in future.
    let _ = ra_tx;
    Ok(())
}

fn forward_to_ra(ra_tx: &mpsc::UnboundedSender<Vec<u8>>, message: Value) -> Result<()> {
    let payload = serde_json::to_vec(&message).context("failed to encode message")?;
    ra_tx
        .send(payload)
        .map_err(|_| anyhow!("rust-analyzer writer task stopped"))
}

async fn send_to_client(state: &Arc<Mutex<SharedState>>, client_id: ClientId, message: Value) {
    let payload = match serde_json::to_vec(&message) {
        Ok(payload) => payload,
        Err(_) => return,
    };
    let sender = {
        let guard = state.lock().await;
        guard.clients.get(&client_id).map(|client| client.sender.clone())
    };
    if let Some(sender) = sender {
        let _ = sender.send(payload);
    }
}

async fn read_message<R: AsyncRead + Unpin>(reader: &mut BufReader<R>) -> Result<Option<Vec<u8>>> {
    let mut content_length = None;

    loop {
        let mut line = String::new();
        let bytes_read = reader
            .read_line(&mut line)
            .await
            .context("failed to read LSP header line")?;

        if bytes_read == 0 {
            return if content_length.is_some() {
                Err(anyhow!("unexpected EOF while reading headers"))
            } else {
                Ok(None)
            };
        }

        if line == "\r\n" {
            break;
        }

        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("Content-Length")
        {
            let parsed = value
                .trim()
                .parse::<usize>()
                .context("invalid Content-Length value")?;
            content_length = Some(parsed);
        }
    }

    let length = content_length.ok_or_else(|| anyhow!("missing Content-Length header"))?;
    let mut payload = vec![0; length];
    reader
        .read_exact(&mut payload)
        .await
        .context("failed to read LSP payload")?;

    Ok(Some(payload))
}

async fn write_message<W: AsyncWrite + Unpin>(writer: &mut W, payload: &[u8]) -> Result<()> {
    let header = format!("Content-Length: {}\r\n\r\n", payload.len());
    writer
        .write_all(header.as_bytes())
        .await
        .context("failed to write LSP header")?;
    writer
        .write_all(payload)
        .await
        .context("failed to write LSP payload")?;
    writer.flush().await.context("failed to flush message")?;
    Ok(())
}
