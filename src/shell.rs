use crate::{
    background,
    config::{Context, read_json, write_json},
    execution::lock_file,
    jupyter::{self, Jupyter, Socket},
    runtime::{self, Api, Target},
};
use anyhow::{Context as _, Result, bail, ensure};
use chrono::{DateTime, Utc};
use clap::{Args, Subcommand};
use crossterm::{
    event::{Event, EventStream, KeyCode, KeyEvent, KeyEventKind, KeyModifiers},
    terminal,
};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, IsTerminal, Read, Seek, SeekFrom, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    time::{Instant, interval, sleep, timeout},
};
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

#[derive(Args)]
#[command(args_conflicts_with_subcommands = true)]
pub struct Options {
    #[arg(short, long)]
    background: bool,
    #[command(flatten)]
    target: Target,
    #[command(subcommand)]
    action: Option<Action>,
}

#[derive(Subcommand)]
enum Action {
    /// Attach to a shell session
    Attach {
        id: u64,
        #[arg(long)]
        no_wait: bool,
        #[arg(long)]
        tail: Option<usize>,
    },
    /// List active shells
    List,
    /// Send raw data or signal
    Send {
        id: u64,
        #[arg(short, long, conflicts_with = "signal")]
        data: Option<String>,
        #[arg(long)]
        signal: Option<String>,
    },
}

#[derive(Serialize, Deserialize)]
struct State {
    id: u64,
    server: Uuid,
    endpoint: String,
    started: DateTime<Utc>,
    address: SocketAddr,
    key: Uuid,
    cols: u16,
    rows: u16,
    status: String,
}

struct Request {
    data: Value,
    ack: oneshot::Sender<Result<()>>,
}

fn root(ctx: &Context) -> PathBuf {
    ctx.root.join("rust-shells")
}
fn dir(ctx: &Context, id: u64) -> PathBuf {
    root(ctx).join(id.to_string())
}

fn active(ctx: &Context, id: u64) -> Result<State> {
    let dir = dir(ctx, id);
    ensure!(
        dir.exists() && background::running(&dir.join("lease"))?,
        "Shell {id} is not running"
    );
    let state: State = read_json(&dir.join("state.json")).context("Shell has no state yet")?;
    ensure!(
        runtime::list(ctx)
            .iter()
            .any(|server| server.id == state.server),
        "Shell {id} does not belong to this profile"
    );
    Ok(state)
}

pub async fn run(ctx: &Context, options: Options) -> Result<()> {
    let api = Api::new(ctx)?;
    match options.action {
        None => {
            let server = api.target(&options.target).await?;
            let id = background::next_id(&root(ctx), "counter")?;
            let dir = dir(ctx, id);
            fs::create_dir_all(&dir)?;
            let (cols, rows) = terminal::size().unwrap_or((120, 30));
            let args = vec![
                "shell-worker".into(),
                server.id.to_string(),
                id.to_string(),
                cols.to_string(),
                rows.to_string(),
            ];
            let info: Value =
                background::start(&args, &dir.join("ready.json"), Duration::from_secs(40)).await?;
            if let Some(error) = info["error"].as_str() {
                bail!("{error}");
            }
            if options.background {
                println!("{id}");
            } else {
                attach(ctx, id, false, None).await?;
            }
        }
        Some(Action::Attach { id, no_wait, tail }) => {
            attach(ctx, id, no_wait || tail.is_some(), tail).await?
        }
        Some(Action::List) => {
            let mut states: Vec<_> = fs::read_dir(root(ctx))
                .into_iter()
                .flatten()
                .flatten()
                .filter_map(|entry| entry.file_name().to_str()?.parse().ok())
                .filter_map(|id| active(ctx, id).ok())
                .collect();
            states.sort_by_key(|state| state.id);
            if states.is_empty() {
                println!("No shell sessions.");
            } else {
                println!("ID\tENDPOINT\tSTATUS\tSTARTED\tATTACHED");
                for state in states {
                    let attached = background::running(&dir(ctx, state.id).join("attach"))?;
                    println!(
                        "{}\t{}\t{}\t{}\t{}",
                        state.id,
                        state.endpoint,
                        state.status,
                        state.started,
                        if attached { "yes" } else { "no" }
                    );
                }
            }
        }
        Some(Action::Send { id, data, signal }) => {
            let input = if let Some(signal) = signal {
                match signal.to_ascii_uppercase().as_str() {
                    "INT" => "\x03".into(),
                    "EOF" => "\x04".into(),
                    "TSTP" => "\x1a".into(),
                    "QUIT" => "\x1c".into(),
                    _ => bail!("Unknown signal {signal:?}. Supported: INT, EOF, TSTP, QUIT"),
                }
            } else if let Some(data) = data {
                unescape(&data)
            } else {
                ensure!(
                    !io::stdin().is_terminal(),
                    "Provide --data, --signal, or pipe data via stdin"
                );
                let mut data = Vec::new();
                io::stdin().read_to_end(&mut data)?;
                String::from_utf8_lossy(&data).into_owned()
            };
            control(&active(ctx, id)?, json!({"data": input})).await?;
        }
    }
    Ok(())
}

fn unescape(value: &str) -> String {
    let mut result = String::new();
    let mut chars = value.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            result.push(ch);
            continue;
        }
        let Some(next) = chars.peek().copied() else {
            result.push('\\');
            break;
        };
        let escaped = match next {
            'n' => Some('\n'),
            'r' => Some('\r'),
            't' => Some('\t'),
            '\\' => Some('\\'),
            'x' => {
                let mut hex = chars.clone();
                hex.next();
                hex.next().zip(hex.next()).and_then(|(first, second)| {
                    let value = first.to_digit(16)? * 16 + second.to_digit(16)?;
                    chars.next();
                    chars.next();
                    char::from_u32(value)
                })
            }
            _ => None,
        };
        if let Some(ch) = escaped {
            chars.next();
            result.push(ch);
        } else {
            result.push('\\');
        }
    }
    result
}

async fn control(state: &State, data: Value) -> Result<()> {
    timeout(Duration::from_secs(5), async {
        let mut stream = TcpStream::connect(state.address).await?;
        let payload = format!("{}\n", json!({"key":state.key,"data":data}));
        stream.write_all(payload.as_bytes()).await?;
        let mut reader = BufReader::new(stream);
        let mut reply = String::new();
        reader.read_line(&mut reply).await?;
        let ack: Value = serde_json::from_str(&reply).context("No acknowledgement from shell")?;
        if let Some(error) = ack["error"].as_str() {
            bail!("{error}");
        }
        Ok(())
    })
    .await
    .context("Shell did not acknowledge input")?
}

pub async fn worker(ctx: &Context, server: Uuid, id: u64, cols: u16, rows: u16) -> Result<()> {
    let dir = dir(ctx, id);
    let lease = lock_file(&dir.join("lease"))?;
    if lease.try_lock().is_err() {
        return Ok(());
    }
    let ready = dir.join("ready.json");
    if let Err(error) = serve(ctx, server, id, &dir, cols, rows).await {
        if !ready.exists() {
            write_json(&ready, &json!({"error": format!("{error:#}")}))?;
        }
        return Err(error);
    }
    Ok(())
}

async fn serve(
    ctx: &Context,
    server_id: Uuid,
    id: u64,
    dir: &Path,
    cols: u16,
    rows: u16,
) -> Result<()> {
    let api = Api::new(ctx)?;
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let (tx, mut rx) = mpsc::channel(32);
    let key = Uuid::new_v4();
    let address = listener.local_addr()?;
    let local = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let tx = tx.clone();
            tokio::spawn(async move {
                let _ = timeout(Duration::from_secs(6), receive_control(stream, key, tx)).await;
            });
        }
    });
    let result = async {
        let mut state = State { id, server: server_id, endpoint: String::new(), started: Utc::now(),
            address, key, cols, rows, status: "running".into() };
        let mut log = private_log(&dir.join("output"))?;
        let mut reconnect = false;
        let mut delay = 1;
        let mut next_keepalive = Instant::now();
        loop {
            let server = runtime::list(ctx).into_iter().find(|server| server.id == server_id).context("Shell runtime was removed")?;
            let server = api.ready_server(server).await?;
            state.endpoint.clone_from(&server.endpoint);
            let jupyter = Jupyter::colab(&server)?;
            let connection = fresh_connection(ctx, &server, &jupyter, &state, reconnect).await;
            let mut socket = match connection {
                Ok(socket) => socket,
                Err(error) if !reconnect => return Err(error),
                Err(_) => { sleep(Duration::from_secs(delay)).await; delay = (delay * 2).min(30); continue; }
            };
            delay = 1;
            state.status = "running".into();
            write_json(&dir.join("state.json"), &state)?;
            if !reconnect { write_json(&dir.join("ready.json"), &json!({"id":id}))?; }
            let mut ticker = interval(Duration::from_secs(1));
            let mut heartbeat = Instant::now();
            let mut last_frame = Instant::now();
            loop {
                tokio::select! {
                    incoming = jupyter::receive(&mut socket) => match incoming {
                        Ok(value) => {
                            last_frame = Instant::now();
                            if let Some(data) = value["data"].as_str() { log.write_all(data.as_bytes())?; }
                        }
                        Err(_) => break,
                    },
                    request = rx.recv() => {
                        let Some(Request { data, ack }) = request else { break };
                        if ack.is_closed() { continue; }
                        if let (Some(cols), Some(rows)) = (data["cols"].as_u64(), data["rows"].as_u64()) {
                            state.cols = (cols as u16).clamp(1, 1000);
                            state.rows = (rows as u16).clamp(1, 1000);
                            write_json(&dir.join("state.json"), &state)?;
                        }
                        let result = jupyter::send(&mut socket, data).await;
                        let failed = result.is_err();
                        let _ = ack.send(result);
                        if failed { break; }
                    }
                    _ = ticker.tick() => {
                        if !runtime::list(ctx).iter().any(|current| current.id == server_id) { return Ok(()); }
                        if heartbeat.elapsed() >= Duration::from_secs(15) {
                            if last_frame.elapsed() >= Duration::from_secs(50) || socket.send(Message::Ping(Vec::new().into())).await.is_err() { break; }
                            heartbeat = Instant::now();
                        }
                        if Instant::now() >= next_keepalive {
                            next_keepalive = Instant::now() + Duration::from_secs(300);
                            if let Ok(Err(error)) = timeout(Duration::from_secs(8), api.keep_alive(&state.endpoint)).await {
                                if runtime::status(&error, reqwest::StatusCode::NOT_FOUND) || runtime::status(&error, reqwest::StatusCode::GONE) { return Ok(()); }
                            }
                        }
                    }
                }
            }
            reconnect = true;
            state.status = "reconnecting".into();
            write_json(&dir.join("state.json"), &state)?;
            while let Ok(request) = rx.try_recv() { let _ = request.ack.send(Err(anyhow::anyhow!("Shell reconnecting; input was not sent"))); }
            sleep(Duration::from_secs(2)).await;
        }
    }.await;
    local.abort();
    result
}

fn private_log(path: &Path) -> Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    options.append(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    Ok(options.open(path)?)
}

async fn receive_control(stream: TcpStream, key: Uuid, tx: mpsc::Sender<Request>) -> Result<()> {
    let mut reader = BufReader::new(stream);
    let mut raw = Vec::new();
    (&mut reader)
        .take(2 * 1024 * 1024)
        .read_until(b'\n', &mut raw)
        .await?;
    let value: Value = serde_json::from_slice(&raw)?;
    ensure!(value["key"] == key.to_string(), "Invalid local shell key");
    let (ack, result) = oneshot::channel();
    tx.send(Request {
        data: value["data"].clone(),
        ack,
    })
    .await?;
    let response = match result.await? {
        Ok(()) => json!({"ok":true}),
        Err(error) => json!({"error":format!("{error:#}")}),
    };
    reader
        .get_mut()
        .write_all(format!("{response}\n").as_bytes())
        .await?;
    Ok(())
}

async fn fresh_connection(
    ctx: &Context,
    server: &runtime::Server,
    jupyter: &Jupyter,
    state: &State,
    reconnect: bool,
) -> Result<Socket> {
    let path = root(ctx).join(format!("{}.bootstrap", server.id));
    let _serial = tokio::task::spawn_blocking(move || -> Result<_> {
        let lock = lock_file(&path)?;
        lock.lock()?;
        Ok(lock)
    })
    .await??;
    let mut socket = jupyter.connection("colab/tty").await?;
    let tmux = format!("cli-rust-{}", state.id);
    let command = if reconnect {
        format!("tmux switch-client -t {tmux}\n")
    } else {
        format!(
            "tmux new-session -d -s {tmux}; tmux set-option -t {tmux} status off; tmux switch-client -t {tmux}\n"
        )
    };
    jupyter::send(&mut socket, json!({"data":command})).await?;
    jupyter::send(&mut socket, json!({"cols":state.cols,"rows":state.rows})).await?;
    sleep(Duration::from_millis(400)).await;
    Ok(socket)
}

async fn attach(ctx: &Context, id: u64, snapshot: bool, tail: Option<usize>) -> Result<()> {
    let state = active(ctx, id)?;
    let folder = dir(ctx, id);
    let mut log = fs::File::open(folder.join("output"))?;
    if snapshot {
        let mut bytes = Vec::new();
        if let Ok(meta) = log.metadata() {
            log.seek(SeekFrom::Start(meta.len().saturating_sub(4 * 1024 * 1024)))?;
        }
        log.read_to_end(&mut bytes)?;
        print!("{}", screen(&bytes, state.rows, state.cols, tail));
        eprintln!("[status: {}]", state.status);
        return Ok(());
    }
    let guard = lock_file(&folder.join("attach"))?;
    ensure!(
        guard.try_lock().is_ok(),
        "Shell {id} already has an interactive client"
    );
    if log.metadata()?.len() > 4 * 1024 * 1024 {
        log.seek(SeekFrom::End(-4 * 1024 * 1024))?;
    }
    let interactive = io::stdin().is_terminal() && io::stdout().is_terminal();
    let _raw = if interactive {
        terminal::enable_raw_mode()?;
        if let Ok((cols, rows)) = terminal::size() {
            control(&state, json!({"cols":cols,"rows":rows})).await.ok();
        }
        Some(Raw)
    } else {
        None
    };
    let mut events = interactive.then(EventStream::new);
    loop {
        let mut bytes = Vec::new();
        log.read_to_end(&mut bytes)?;
        if !bytes.is_empty() {
            io::stdout().write_all(&bytes)?;
            io::stdout().flush()?;
        }
        if !background::running(&folder.join("lease"))? {
            return Ok(());
        }
        tokio::select! {
            _ = sleep(Duration::from_millis(75)) => (),
            _ = tokio::signal::ctrl_c(), if !interactive => return Ok(()),
            event = async { events.as_mut().unwrap().next().await }, if interactive => {
                let data = match event.transpose()? {
                    Some(Event::Resize(cols, rows)) => json!({"cols":cols,"rows":rows}),
                    Some(Event::Paste(text)) => json!({"data":text}),
                    Some(Event::Key(event)) if event.kind != KeyEventKind::Release => {
                        match key_data(event) { Some(data) => json!({"data":data}), None => return Ok(()) }
                    }
                    None => return Ok(()),
                    _ => continue,
                };
                if let Err(error) = control(&state, data).await {
                    eprintln!("\r\n[{error:#}]\r");
                }
            }
        }
    }
}

struct Raw;
impl Drop for Raw {
    fn drop(&mut self) {
        let _ = terminal::disable_raw_mode();
    }
}

fn screen(bytes: &[u8], rows: u16, cols: u16, tail: Option<usize>) -> String {
    let mut term = vt100::Parser::new(rows.clamp(1, 1000), cols.clamp(1, 1000), 8_000);
    term.process(bytes);
    let scrollback = 8_000;
    term.screen_mut().set_scrollback(scrollback);
    let history = term.screen().scrollback();
    let mut lines = Vec::new();
    for page in 0..history.div_ceil(rows.max(1) as usize) {
        let pos = history.saturating_sub(page * rows.max(1) as usize);
        term.screen_mut().set_scrollback(pos);
        lines.extend(
            term.screen()
                .rows(0, cols)
                .take(pos.min(rows as usize))
                .map(|line| line.trim_end().to_owned()),
        );
    }
    term.screen_mut().set_scrollback(0);
    lines.extend(term.screen().contents().lines().map(str::to_owned));
    while lines.last().is_some_and(|line| line.is_empty()) {
        lines.pop();
    }
    let start = lines.len().saturating_sub(tail.unwrap_or(lines.len()));
    let output = lines[start..].join("\n");
    if output.is_empty() {
        output
    } else {
        format!("{output}\n")
    }
}

fn key_data(event: KeyEvent) -> Option<String> {
    let ctrl = event.modifiers.contains(KeyModifiers::CONTROL);
    let value = match event.code {
        KeyCode::Char('\\') if ctrl => return None,
        KeyCode::Char(c) if ctrl && c.is_ascii() => {
            char::from(c.to_ascii_uppercase() as u8 & 31).to_string()
        }
        KeyCode::Char(c) => c.to_string(),
        KeyCode::Enter => "\r".into(),
        KeyCode::Tab => "\t".into(),
        KeyCode::BackTab => "\x1b[Z".into(),
        KeyCode::Backspace => "\x7f".into(),
        KeyCode::Esc => "\x1b".into(),
        KeyCode::Up => "\x1b[A".into(),
        KeyCode::Down => "\x1b[B".into(),
        KeyCode::Right => "\x1b[C".into(),
        KeyCode::Left => "\x1b[D".into(),
        KeyCode::Home => "\x1b[H".into(),
        KeyCode::End => "\x1b[F".into(),
        KeyCode::PageUp => "\x1b[5~".into(),
        KeyCode::PageDown => "\x1b[6~".into(),
        KeyCode::Insert => "\x1b[2~".into(),
        KeyCode::Delete => "\x1b[3~".into(),
        KeyCode::F(n @ 1..=4) => format!("\x1bO{}", char::from(b'P' + n - 1)),
        _ => String::new(),
    };
    Some(if event.modifiers.contains(KeyModifiers::ALT) {
        format!("\x1b{value}")
    } else {
        value
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_input_and_renders_terminal_updates() {
        assert_eq!(unescape(r"ls\n\x03\\\t\x0g"), "ls\n\x03\\\t\\x0g");
        assert_eq!(screen(b"old\rnew\r\nlast", 4, 20, Some(1)), "last\n");
        assert_eq!(screen(b"old\rnew\r\nlast", 4, 20, None), "new\nlast\n");
        assert!(key_data(KeyEvent::new(KeyCode::Char('\\'), KeyModifiers::CONTROL)).is_none());
    }
}
