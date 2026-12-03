use crate::{
    auth, background,
    config::{Context, detach, read_json, write_json},
    jupyter::{self, Completion, Integrity, Jupyter, Socket},
    runtime::{self, Api, Server, Target},
};
use anyhow::{Context as _, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::{DateTime, Utc};
use clap::{Args, Subcommand};
use futures::SinkExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    env, fs,
    io::{self, BufRead, BufReader, IsTerminal, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tokio::{
    sync::oneshot,
    time::{Instant, sleep, timeout},
};
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

#[derive(Args)]
#[command(subcommand_precedence_over_arg = true)]
pub struct Options {
    pub code: Option<String>,
    #[arg(short, long, conflicts_with = "code")]
    pub file: Option<PathBuf>,
    #[arg(short, long)]
    pub output_dir: Option<PathBuf>,
    #[arg(short, long)]
    pub background: bool,
    #[command(flatten)]
    pub target: Target,
    #[command(subcommand)]
    pub action: Option<Action>,
}

#[derive(Subcommand)]
pub enum Action {
    /// Replay or follow an execution
    Attach {
        id: u64,
        #[command(flatten)]
        target: Target,
        #[arg(long)]
        no_wait: bool,
        #[arg(long)]
        tail: Option<usize>,
    },
    /// List executions
    List(Target),
    /// Send input or interrupt an execution
    Send {
        id: u64,
        #[command(flatten)]
        target: Target,
        #[arg(long)]
        stdin: Option<String>,
        #[arg(long)]
        interrupt: bool,
    },
    /// Clear completed execution records
    Clear {
        id: Option<u64>,
        #[command(flatten)]
        target: Target,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Record {
    id: u64,
    code: String,
    started_at: DateTime<Utc>,
    finished_at: Option<DateTime<Utc>>,
    status: State,
    output_dir: PathBuf,
    recovery: Option<Recovery>,
    error: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum State {
    Running,
    Done,
    Error,
    Crashed,
    Input,
    Auth,
}

impl State {
    fn name(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Done => "done",
            Self::Error => "error",
            Self::Crashed => "crashed",
            Self::Input => "input",
            Self::Auth => "auth",
        }
    }
    fn finished(self) -> bool {
        matches!(self, Self::Done | Self::Error | Self::Crashed)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Recovery {
    kernel_id: String,
    session: String,
    message: String,
    journal: bool,
    cursor: u64,
    completion: Completion,
    pending: Option<Value>,
    rendered: usize,
    #[serde(default)]
    generation: Option<Uuid>,
}

#[derive(Serialize, Deserialize)]
struct Control {
    stdin: Option<String>,
    interrupt: bool,
    prompt: Option<String>,
}

struct Store {
    dir: PathBuf,
}

impl Store {
    fn new(ctx: &Context, server: Uuid) -> Self {
        Self {
            dir: ctx.root.join(format!("rust-exec-{server}")),
        }
    }
    fn path(&self, id: u64) -> PathBuf {
        self.dir.join(format!("{id}.json"))
    }
    fn log(&self, id: u64) -> PathBuf {
        self.dir.join(format!("{id}.ndjson"))
    }
    fn control(&self, id: u64) -> PathBuf {
        self.dir.join(format!("{id}.control"))
    }
    fn generation(&self) -> Option<Uuid> {
        read_json(&self.dir.join("kernel-generation.json"))
    }
    fn lease(&self, id: u64) -> Result<fs::File> {
        lock_file(&self.dir.join(format!("{id}.lease")))
    }
    fn get(&self, id: u64) -> Result<Record> {
        read_json(&self.path(id)).with_context(|| format!("Execution {id} not found"))
    }
    fn save(&self, record: &Record) -> Result<()> {
        write_json(&self.path(record.id), record)
    }
    fn records(&self) -> Vec<Record> {
        let mut records: Vec<_> = fs::read_dir(&self.dir)
            .into_iter()
            .flatten()
            .flatten()
            .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "json"))
            .filter_map(|entry| read_json::<Record>(&entry.path()))
            .collect();
        records.sort_by_key(|record| record.id);
        records
    }
    fn reserve(&self, code: String, output_dir: PathBuf) -> Result<u64> {
        fs::create_dir_all(&self.dir)?;
        let lock = lock_file(&self.dir.join("counter.lock"))?;
        lock.lock()?;
        let counter = self.dir.join("counter");
        let previous = read_json::<u64>(&counter).unwrap_or_default();
        let id = previous.checked_add(1).context("Execution IDs exhausted")?;
        write_json(&counter, &id)?;
        self.save(&Record {
            id,
            code,
            output_dir,
            started_at: Utc::now(),
            finished_at: None,
            status: State::Running,
            recovery: None,
            error: None,
        })?;
        Ok(id)
    }
    fn output(&self, record: &Record, event: &Value) -> Result<()> {
        let mut data = serde_json::to_vec(event)?;
        data.push(b'\n');
        let mut options = fs::OpenOptions::new();
        options.append(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(self.log(record.id))?;
        file.write_all(&data)?;
        file.sync_data()?;
        Ok(())
    }
    #[cfg(test)]
    fn outputs(&self, id: u64) -> Result<Vec<Value>> {
        let text = match fs::read_to_string(self.log(id)) {
            Ok(text) => text,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        text.split_inclusive('\n')
            .filter_map(|line| line.strip_suffix('\n'))
            .map(|line| serde_json::from_str(line).context("Invalid execution log"))
            .collect()
    }
}

pub fn record_restart(ctx: &Context, server: Uuid) -> Result<()> {
    let store = Store::new(ctx, server);
    write_json(&store.dir.join("kernel-generation.json"), &Uuid::new_v4())
}

pub fn lock_file(path: &Path) -> Result<fs::File> {
    Ok(fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?)
}

pub fn read_code(code: Option<String>, file: Option<PathBuf>) -> Result<String> {
    if let Some(file) = file {
        return Ok(fs::read_to_string(file)?);
    }
    if let Some(code) = code {
        return Ok(code);
    }
    ensure!(
        !io::stdin().is_terminal(),
        "Provide code as argument, use -f <file>, or pipe code via stdin"
    );
    let mut code = String::new();
    io::stdin().read_to_string(&mut code)?;
    Ok(code)
}

pub fn output_dir(
    value: Option<PathBuf>,
    ctx: &Context,
    id: impl std::fmt::Display,
) -> Result<PathBuf> {
    let path = value.unwrap_or_else(|| ctx.root.join("outputs").join(id.to_string()));
    let expanded = if let Ok(rest) = path.strip_prefix("~") {
        dirs::home_dir()
            .context("Cannot locate the home directory")?
            .join(rest)
    } else {
        path
    };
    Ok(std::path::absolute(expanded)?)
}

pub async fn run(ctx: &Context, options: Options) -> Result<()> {
    let api = Api::new(ctx)?;
    let mut target = match &options.action {
        Some(
            Action::Attach { target, .. }
            | Action::List(target)
            | Action::Send { target, .. }
            | Action::Clear { target, .. },
        ) => target,
        None => &options.target,
    }
    .clone();
    if options.action.is_some() {
        ensure!(
            options.code.is_none()
                && options.file.is_none()
                && options.output_dir.is_none()
                && !options.background,
            "Code, --file, --output-dir and --background apply to 'colab-rs exec' without a subcommand"
        );
        if target.endpoint.is_none() {
            target.endpoint.clone_from(&options.target.endpoint);
        }
    }
    let server = api.target(&target).await?;
    let store = Store::new(ctx, server.id);
    match options.action {
        None => {
            let code = read_code(options.code, options.file)?;
            let id = store.reserve(code, output_dir(options.output_dir, ctx, server.id)?)?;
            start(server.id, id)?;
            if options.background {
                println!("{id}");
                Ok(())
            } else {
                attach(ctx, &server, &store, id, false, None).await
            }
        }
        Some(Action::Attach {
            id, no_wait, tail, ..
        }) => attach(ctx, &server, &store, id, no_wait || tail.is_some(), tail).await,
        Some(Action::List(_)) => {
            let records = store.records();
            if records.is_empty() {
                println!("No executions.");
                return Ok(());
            }
            println!("ID\tSTATUS\tELAPSED\tSTARTED\tOUTPUTS\tCODE");
            for record in records {
                let end = record.finished_at.unwrap_or_else(Utc::now);
                println!(
                    "{}\t{}\t{}s\t{}\t{}\t{}",
                    record.id,
                    record.status.name(),
                    (end - record.started_at).num_seconds().max(0),
                    record.started_at,
                    record
                        .recovery
                        .as_ref()
                        .map_or(0, |checkpoint| checkpoint.rendered),
                    record
                        .code
                        .lines()
                        .next()
                        .unwrap_or("")
                        .chars()
                        .take(100)
                        .collect::<String>()
                );
            }
            Ok(())
        }
        Some(Action::Send {
            id,
            stdin,
            interrupt,
            ..
        }) => submit_control(&store, id, stdin, interrupt),
        Some(Action::Clear { id, .. }) => {
            let mut cleared = 0;
            for record in store
                .records()
                .into_iter()
                .filter(|record| id.is_none_or(|id| id == record.id) && record.status.finished())
            {
                let guard = store.lease(record.id)?;
                if guard.try_lock().is_err() {
                    continue;
                }
                fs::remove_file(store.path(record.id))?;
                let _ = fs::remove_file(store.log(record.id));
                let _ = fs::remove_file(store.control(record.id));
                cleared += 1;
            }
            if let Some(id) = id {
                if cleared > 0 {
                    println!("Cleared execution {id}.");
                } else {
                    println!("Execution {id} not found or still running.");
                }
            } else {
                println!(
                    "Cleared {cleared} execution{}.",
                    if cleared == 1 { "" } else { "s" }
                );
            }
            Ok(())
        }
    }
}

fn start(server: Uuid, id: u64) -> Result<()> {
    detach(&mut Command::new(env::current_exe()?))
        .arg("exec-worker")
        .arg(server.to_string())
        .arg(id.to_string())
        .spawn()?;
    Ok(())
}

pub async fn worker(ctx: &Context, server_id: Uuid, id: u64) -> Result<()> {
    let store = Store::new(ctx, server_id);
    let lease = store.lease(id)?;
    if lease.try_lock().is_err() {
        return Ok(());
    }
    let mut record = store.get(id)?;
    if record.status.finished() {
        return Ok(());
    }
    let result = async {
        wait_for_turn(&store, server_id, id).await?;
        let path = store.dir.join("kernel.lock");
        let _kernel = tokio::task::spawn_blocking(move || -> Result<_> {
            let lock = lock_file(&path)?;
            lock.lock()?;
            Ok(lock)
        })
        .await??;
        let server = runtime::list(ctx)
            .into_iter()
            .find(|server| server.id == server_id)
            .context("Runtime was removed")?;
        let api = Api::new(ctx)?;
        let server = api.ready_server(server).await?;
        execute_remote(&api, server, &store, &mut record).await
    }
    .await;
    record.finished_at = Some(Utc::now());
    record.status = match result {
        Ok(true) => State::Error,
        Ok(false) => State::Done,
        Err(error) => {
            record.error = Some(format!("{error:#}"));
            State::Crashed
        }
    };
    store.save(&record)?;
    let _ = fs::remove_file(store.control(id));
    Ok(())
}

async fn wait_for_turn(store: &Store, server: Uuid, id: u64) -> Result<()> {
    let mut last_attempt = Instant::now() - Duration::from_secs(2);
    while let Some(previous) = store
        .records()
        .into_iter()
        .find(|job| job.id < id && !job.status.finished())
    {
        if last_attempt.elapsed() >= Duration::from_secs(2) {
            if !background::running(&store.dir.join(format!("{}.lease", previous.id)))? {
                start(server, previous.id)?;
            }
            last_attempt = Instant::now();
        }
        sleep(Duration::from_millis(500)).await;
    }
    Ok(())
}

async fn execute_remote(
    api: &Api<'_>,
    mut server: Server,
    store: &Store,
    record: &mut Record,
) -> Result<bool> {
    let mut jupyter = Jupyter::colab(&server)?;
    let mut socket;
    let journal_supported = server.kernel_name == "python3";
    if record.recovery.is_none() {
        let session = Uuid::new_v4().to_string();
        let id = Uuid::new_v4().to_string();
        let (kernel, connected) = jupyter
            .connect_kernel(&server.kernel_name, &session)
            .await?;
        socket = Some(connected);
        if journal_supported {
            jupyter
                .install_journal(socket.as_mut().unwrap(), &session)
                .await?;
        }
        record.recovery = Some(Recovery {
            kernel_id: kernel,
            session,
            message: id,
            journal: journal_supported,
            cursor: 0,
            completion: Completion::default(),
            pending: None,
            rendered: 0,
            generation: store.generation(),
        });
        store.save(record)?;
        let state = record.recovery.as_ref().unwrap();
        if jupyter::send(
            socket.as_mut().unwrap(),
            jupyter::execute(&state.session, &state.message, &record.code, false),
        )
        .await
        .is_err()
        {
            socket = None;
        }
    } else {
        repair_log(store, record)?;
        socket = None;
    }

    let mut service = tokio::time::interval(Duration::from_millis(300));
    let mut next_reconnect = Instant::now();
    let mut next_auth = Instant::now();
    let mut next_token_check = Instant::now() + Duration::from_secs(15);
    let mut disconnected_at = Instant::now();
    let mut next_probe = Instant::now() + Duration::from_secs(20);
    let mut last_frame = Instant::now();
    loop {
        let state = record.recovery.as_ref().unwrap();
        if state.completion.finished() {
            if state.journal {
                let _ = jupyter.remove_journal(&state.session, &state.message).await;
            }
            return Ok(state.completion.failed);
        }
        ensure!(
            state.generation == store.generation(),
            "The kernel was restarted during this execution"
        );
        if socket.is_none() && !state.journal {
            bail!(
                "Kernel connection lost. Automatic recovery requires the Python execution journal."
            );
        }
        tokio::select! {
            result = async { jupyter::receive(socket.as_mut().unwrap()).await }, if socket.is_some() => {
                match result {
                    Ok(event) => {
                        last_frame = Instant::now();
                        if event["metadata"]["colab_cli_journal"]["ok"] == false {
                            return Err(Integrity("Remote execution journal failed").into());
                        }
                        let gap = journal_seq(&event).is_some_and(|seq| seq > record.recovery.as_ref().unwrap().cursor + 1);
                        if gap
                            && let Err(error) = reconcile(&jupyter, store, record).await {
                                if error.is::<Integrity>() { return Err(error); }
                                socket = None;
                                disconnected_at = Instant::now();
                                continue;
                            }
                        if journal_seq(&event).is_some_and(|seq| seq > record.recovery.as_ref().unwrap().cursor + 1) {
                            socket = None;
                            disconnected_at = Instant::now();
                        } else { apply(store, record, event)?; }
                    }
                    Err(_) => { socket = None; disconnected_at = Instant::now(); }
                }
            }
            _ = service.tick() => {
                let state = record.recovery.as_ref().unwrap();
                if socket.is_none() && Instant::now() >= next_reconnect {
                    ensure!(disconnected_at.elapsed() < Duration::from_secs(180), "Timed out recovering the kernel connection");
                    next_reconnect = Instant::now() + Duration::from_secs(2);
                    if let Ok(updated) = api.ready_server(server.clone()).await {
                        server = updated;
                        jupyter = Jupyter::colab(&server)?;
                    }
                    let connection = jupyter.open_kernel(&state.kernel_id, &state.session).await;
                    if let Err(error) = reconcile(&jupyter, store, record).await
                        && error.is::<Integrity>() { return Err(error); }
                    if let Ok(connected) = connection {
                        socket = Some(connected);
                        last_frame = Instant::now();
                    }
                }
                if Instant::now() >= next_token_check {
                    next_token_check = Instant::now() + Duration::from_secs(15);
                    if server.token_expiry <= Utc::now() + chrono::TimeDelta::seconds(60) {
                        match timeout(Duration::from_secs(10), api.ready_server(server.clone())).await {
                            Ok(Ok(updated)) => {
                                if updated.token != server.token || updated.proxy_url != server.proxy_url {
                                    jupyter = Jupyter::colab(&updated)?;
                                }
                                server = updated;
                            }
                            Ok(Err(error)) if runtime::released(&error) => bail!("Runtime {} was released", server.endpoint),
                            _ => (),
                        }
                    }
                }
                if !runtime::list(api.context()).iter().any(|current| current.id == server.id) {
                    bail!("Runtime {} was removed", server.endpoint);
                }
                if Instant::now() >= next_probe {
                    next_probe = Instant::now() + Duration::from_secs(20);
                    if let Some(connected) = socket.as_mut()
                        && (last_frame.elapsed() > Duration::from_secs(65) || connected.send(Message::Ping(Vec::new().into())).await.is_err()) {
                            socket = None;
                            disconnected_at = Instant::now();
                        }
                    if record.recovery.as_ref().unwrap().journal && socket.is_some()
                        && let Err(error) = reconcile(&jupyter, store, record).await
                            && error.is::<Integrity>() { return Err(error); }
                }
                if let Some(connected) = socket.as_mut() {
                    if let Err(error) = handle_control(&jupyter, connected, store, record).await {
                        if error.is::<tokio_tungstenite::tungstenite::Error>() {
                            socket = None;
                            disconnected_at = Instant::now();
                            continue;
                        }
                        return Err(error);
                    }
                    if record.status == State::Auth && Instant::now() >= next_auth {
                        next_auth = Instant::now() + Duration::from_secs(5);
                        if let Err(error) = handle_auth(api, &server.endpoint, connected, store, record).await
                            && error.is::<tokio_tungstenite::tungstenite::Error>() {
                                socket = None;
                                disconnected_at = Instant::now();
                            }
                    }
                }
            }
        }
    }
}

fn repair_log(store: &Store, record: &mut Record) -> Result<()> {
    let state = record.recovery.as_mut().unwrap();
    let path = store.log(record.id);
    let mut file = match fs::OpenOptions::new().read(true).write(true).open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let mut data = Vec::new();
    file.read_to_end(&mut data)?;
    let mut keep = 0;
    let mut count = 0;
    for line in data.split_inclusive(|b| *b == b'\n') {
        if !line.ends_with(b"\n") || count >= state.rendered {
            break;
        }
        keep += line.len();
        count += 1;
    }
    ensure!(
        count == state.rendered,
        "Execution log is shorter than its checkpoint"
    );
    file.set_len(keep as u64)?;
    Ok(())
}

async fn reconcile(jupyter: &Jupyter, store: &Store, record: &mut Record) -> Result<()> {
    let state = record.recovery.as_ref().unwrap();
    let rows = timeout(
        Duration::from_secs(12),
        jupyter.journal(&state.session, &state.message, state.cursor),
    )
    .await??;
    for row in rows {
        let expected = record.recovery.as_ref().unwrap().cursor + 1;
        ensure!(
            row["seq"].as_u64() == Some(expected),
            Integrity("Execution journal has a sequence gap")
        );
        apply(store, record, row)?;
    }
    Ok(())
}

fn journal_seq(event: &Value) -> Option<u64> {
    event["seq"]
        .as_u64()
        .or_else(|| event["metadata"]["colab_cli_journal"]["seq"].as_u64())
}

fn apply(store: &Store, record: &mut Record, event: Value) -> Result<()> {
    let state = record.recovery.as_mut().unwrap();
    let tag = &event["metadata"]["colab_cli_journal"];
    if event["parent_header"]["msg_id"] != state.message && tag["exec"] != state.message {
        return Ok(());
    }
    if let Some(seq) = journal_seq(&event) {
        if seq <= state.cursor {
            return Ok(());
        }
        ensure!(
            seq == state.cursor + 1,
            Integrity("Execution journal has a sequence gap")
        );
        state.cursor = seq;
    } else if state.journal && event["header"]["msg_type"] != "colab_request" {
        // A healthy Python journal is the authority for completion and output.
        return Ok(());
    }
    let kind = runtime::display(&event["header"]["msg_type"]);
    let mut visible = None;
    match kind {
        "stream" | "execute_result" | "display_data" | "error" => visible = Some(event.clone()),
        "execute_reply" if event["content"]["status"] != "ok" && !state.completion.failed => {
            let mut error = event.clone();
            error["header"]["msg_type"] = json!("error");
            visible = Some(error);
        }
        "input_request" => {
            state.pending = Some(event.clone());
            record.status = State::Input;
        }
        "colab_request" if event["metadata"]["colab_request_type"] == "request_auth" => {
            state.pending = Some(event.clone());
            record.status = State::Auth;
        }
        "colab_cli_input_received" => {
            let request = &event["content"]["request_id"];
            if state
                .pending
                .as_ref()
                .is_some_and(|pending| pending["header"]["msg_id"] == *request)
            {
                state.pending = None;
                record.status = State::Running;
            }
        }
        _ => (),
    }
    state.completion.apply(&event);
    if let Some(mut visible) = visible {
        let ordinal = state.rendered;
        state.rendered += 1;
        save_images(
            &mut visible,
            &record.output_dir,
            &format!("{}-{ordinal}", state.message),
        )?;
        store.output(record, &visible)?;
    }
    store.save(record)
}

fn save_images(event: &mut Value, dir: &Path, label: &str) -> Result<()> {
    let mut saved = serde_json::Map::new();
    for (mime, ext) in [
        ("image/png", "png"),
        ("image/jpeg", "jpg"),
        ("image/gif", "gif"),
        ("image/svg+xml", "svg"),
    ] {
        if let Some(content) = event["content"]["data"][mime].as_str() {
            let path = dir.join(format!("{label}.{ext}"));
            let data = if ext == "svg" {
                content.as_bytes().to_vec()
            } else {
                STANDARD.decode(content)?
            };
            crate::config::write_atomic(&path, &data)?;
            saved.insert(mime.into(), json!(path));
        }
    }
    if !saved.is_empty() {
        event["savedPaths"] = Value::Object(saved);
    }
    Ok(())
}

fn submit_control(store: &Store, id: u64, stdin: Option<String>, interrupt: bool) -> Result<()> {
    ensure!(
        stdin.is_some() || interrupt,
        "Provide --stdin <value> or --interrupt"
    );
    let record = store.get(id)?;
    ensure!(
        !record.status.finished(),
        "Execution {id} is already finished"
    );
    ensure!(
        stdin.is_none() || record.status == State::Input,
        "Execution {id} is not waiting for input"
    );
    let prompt = record
        .recovery
        .as_ref()
        .and_then(|state| state.pending.as_ref())
        .and_then(|message| message["header"]["msg_id"].as_str())
        .map(str::to_owned);
    write_json(
        &store.control(id),
        &Control {
            stdin,
            interrupt,
            prompt,
        },
    )
}

async fn handle_control(
    jupyter: &Jupyter,
    socket: &mut Socket,
    store: &Store,
    record: &mut Record,
) -> Result<()> {
    let path = store.control(record.id);
    let Some(control) = read_json::<Control>(&path) else {
        return Ok(());
    };
    let state = record.recovery.as_mut().unwrap();
    if control.interrupt {
        jupyter.interrupt(&state.kernel_id).await?;
    }
    if let (Some(text), Some(pending)) = (control.stdin, &state.pending)
        && pending["header"]["msg_id"].as_str() == control.prompt.as_deref()
        && record.status == State::Input
    {
        let guard = if pending["metadata"]["colab_cli_input_guard"] == true {
            json!({"colab_cli_input_request": pending["header"]["msg_id"]})
        } else {
            json!({})
        };
        let guarded = guard.is_object() && !guard.as_object().unwrap().is_empty();
        reply(socket, state, json!(text), guard).await?;
        if !guarded {
            state.pending = None;
            record.status = State::Running;
            store.save(record)?;
        }
    }
    let _ = fs::remove_file(path);
    Ok(())
}

async fn reply(socket: &mut Socket, state: &Recovery, value: Value, metadata: Value) -> Result<()> {
    let mut message = jupyter::message(
        &state.session,
        &Uuid::new_v4().to_string(),
        "stdin",
        "input_reply",
        json!({"value": value}),
        metadata,
    );
    if let Some(pending) = &state.pending {
        message["parent_header"] = pending["header"].clone();
    }
    jupyter::send(socket, message).await
}

async fn handle_auth(
    api: &Api<'_>,
    endpoint: &str,
    socket: &mut Socket,
    store: &Store,
    record: &mut Record,
) -> Result<()> {
    let state = record.recovery.as_mut().unwrap();
    let Some(pending) = state.pending.as_mut() else {
        return Ok(());
    };
    let kind = runtime::display(&pending["content"]["request"]["authType"]).to_owned();
    if !matches!(kind.as_str(), "dfs_ephemeral" | "auth_user_ephemeral") {
        bail!("Unsupported Colab credential request");
    }
    let id = pending["metadata"]["colab_msg_id"].clone();
    let response = api.propagate(endpoint, &kind, false).await?;
    if response["success"] == true {
        reply(
            socket,
            state,
            json!({"type": "colab_reply", "colab_msg_id": id}),
            json!({}),
        )
        .await?;
        state.pending = None;
        record.status = State::Running;
        store.save(record)?;
    } else {
        let dry_run = if response["unauthorized_redirect_uri"].is_string() {
            response
        } else {
            api.propagate(endpoint, &kind, true).await?
        };
        if dry_run["unauthorized_redirect_uri"].is_string()
            && pending["url"] != dry_run["unauthorized_redirect_uri"]
        {
            pending["url"] = dry_run["unauthorized_redirect_uri"].clone();
            store.save(record)?;
        }
    }
    Ok(())
}

async fn attach(
    ctx: &Context,
    server: &Server,
    store: &Store,
    id: u64,
    snapshot: bool,
    tail: Option<usize>,
) -> Result<()> {
    let mut position = 0;
    let mut offset = 0;
    let mut log = None;
    let mut seen_error = false;
    let mut prompt = None;
    let mut input = None;
    let mut interrupted = false;
    let mut last_start = Instant::now() - Duration::from_secs(2);
    loop {
        let record = store.get(id)?;
        let count = record.recovery.as_ref().map_or(0, |state| state.rendered);
        if position < count {
            let reader = match &mut log {
                Some(reader) => reader,
                None => log.insert(BufReader::new(fs::File::open(store.log(id))?)),
            };
            let first = tail.map_or(0, |n| count.saturating_sub(n));
            let mut line = String::new();
            while position < count {
                line.clear();
                offset += reader.read_line(&mut line)? as u64;
                ensure!(
                    line.ends_with('\n'),
                    "Execution log is missing a committed output"
                );
                if position >= first {
                    let event: Value = serde_json::from_str(&line)?;
                    seen_error |= event["header"]["msg_type"] == "error";
                    render(&event)?;
                }
                position += 1;
            }
            // Discard any bytes read ahead from an output whose checkpoint has
            // yet to be committed. A replacement worker may truncate them.
            reader.seek(SeekFrom::Start(offset))?;
        }
        if let Some(pending) = record
            .recovery
            .as_ref()
            .and_then(|state| state.pending.as_ref())
        {
            let key = format!(
                "{}:{}:{}",
                pending["header"]["msg_type"], pending["header"]["msg_id"], pending["url"]
            );
            if prompt.as_ref() != Some(&key) {
                prompt = Some(key);
                if record.status == State::Auth {
                    if let Some(url) = pending["url"].as_str() {
                        eprintln!("[waiting for authorization]\n{url}");
                        if !snapshot && !ctx.json && io::stdin().is_terminal() {
                            auth::open_browser(url);
                        }
                    } else {
                        eprintln!("[waiting for authorization]");
                    }
                } else if record.status == State::Input {
                    let text = runtime::display(&pending["content"]["prompt"]).to_owned();
                    let password = pending["content"]["password"] == true;
                    if snapshot {
                        eprintln!("[waiting for input: {text:?}]");
                    } else {
                        input = Some(prompt_input(text, password));
                    }
                }
            }
        }
        if snapshot {
            eprintln!("[status: {}]", record.status.name());
        }
        if snapshot || record.status.finished() {
            if let Some(error) = record.error {
                bail!("{error}");
            }
            ensure!(
                record.status != State::Error && !seen_error,
                "Kernel execution failed"
            );
            return Ok(());
        }
        if last_start.elapsed() >= Duration::from_secs(2) {
            let lease = store.lease(id)?;
            if lease.try_lock().is_ok() {
                drop(lease);
                start(server.id, id)?;
            }
            last_start = Instant::now();
        }
        tokio::select! {
            _ = sleep(Duration::from_millis(120)) => (),
            _ = tokio::signal::ctrl_c() => {
                ensure!(!interrupted, "Execution detached");
                interrupted = true;
                submit_control(store, id, None, true)?;
            }
            answer = async { input.as_mut().unwrap().await }, if input.is_some() => {
                input = None;
                submit_control(store, id, Some(answer??), false)?;
            }
        }
    }
}

fn prompt_input(prompt: String, password: bool) -> oneshot::Receiver<Result<String>> {
    let (sender, receiver) = oneshot::channel();
    std::thread::spawn(move || {
        let _ = sender.send(read_input(&prompt, password));
    });
    receiver
}

fn read_input(prompt: &str, password: bool) -> Result<String> {
    if !io::stdin().is_terminal() {
        return Ok(String::new());
    }
    if password {
        return Ok(rpassword::prompt_password(prompt)?);
    }
    eprint!("{prompt}");
    io::stderr().flush()?;
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    Ok(input.trim_end_matches(['\r', '\n']).to_owned())
}

pub fn render(event: &Value) -> Result<()> {
    let content = &event["content"];
    match runtime::display(&event["header"]["msg_type"]) {
        "stream" => {
            let text = runtime::display(&content["text"]);
            if content["name"] == "stderr" {
                eprint!("{text}");
                io::stderr().flush()?;
            } else {
                print!("{text}");
                io::stdout().flush()?;
            }
        }
        "execute_result" | "display_data" => {
            if let Some(text) = content["data"]["text/plain"].as_str() {
                println!("{text}");
            }
            if let Some(paths) = event["savedPaths"].as_object() {
                for (mime, path) in paths {
                    println!("[saved {mime} → {}]", runtime::display(path));
                }
            }
        }
        "error" => {
            if let Some(lines) = content["traceback"]
                .as_array()
                .filter(|lines| !lines.is_empty())
            {
                for line in lines {
                    eprintln!("{}", runtime::display(line));
                }
            } else {
                eprintln!(
                    "{}: {}",
                    runtime::display(&content["ename"]),
                    runtime::display(&content["evalue"])
                );
            }
        }
        _ => (),
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum DirectMode {
    Plain,
    Private,
    Recoverable,
}

struct DirectChannel<'a> {
    jupyter: &'a Jupyter,
    kernel: &'a str,
    session: &'a str,
    execution: &'a str,
    socket: Option<Socket>,
    cursor: Option<u64>,
    backlog: VecDeque<Value>,
    reconnect_started: Option<Instant>,
    last_frame: Instant,
}

impl DirectChannel<'_> {
    async fn recover(&mut self) -> Result<()> {
        let Some(cursor) = self.cursor else {
            bail!("Jupyter WebSocket disconnected");
        };
        let cutoff =
            *self.reconnect_started.get_or_insert_with(Instant::now) + Duration::from_secs(180);
        ensure!(
            Instant::now() < cutoff,
            "Timed out recovering the kernel connection"
        );
        let connection = self.jupyter.open_kernel(self.kernel, self.session).await;
        self.load_journal(cursor).await?;
        if let Ok(socket) = connection {
            self.socket = Some(socket);
            self.reconnect_started = None;
            self.last_frame = Instant::now();
        } else if self.backlog.is_empty() {
            sleep(Duration::from_secs(2)).await;
        }
        Ok(())
    }

    async fn load_journal(&mut self, cursor: u64) -> Result<()> {
        let rows = timeout(
            Duration::from_secs(12),
            self.jupyter.journal(self.session, self.execution, cursor),
        )
        .await;
        match rows {
            Ok(Ok(rows)) => self.backlog.extend(rows),
            Ok(Err(error)) if error.is::<Integrity>() => return Err(error),
            _ => (),
        }
        Ok(())
    }

    async fn next(&mut self) -> Result<Value> {
        loop {
            let replayed = !self.backlog.is_empty();
            let event = if let Some(row) = self.backlog.pop_front() {
                row
            } else if let Some(socket) = self.socket.as_mut() {
                if let Some(cursor) = self.cursor {
                    match timeout(Duration::from_secs(20), jupyter::receive(socket)).await {
                        Ok(Ok(event)) => {
                            self.last_frame = Instant::now();
                            event
                        }
                        Ok(Err(_)) => {
                            self.socket = None;
                            continue;
                        }
                        Err(_) => {
                            if self.last_frame.elapsed() > Duration::from_secs(60)
                                || socket.send(Message::Ping(Vec::new().into())).await.is_err()
                            {
                                self.socket = None;
                            }
                            self.load_journal(cursor).await?;
                            continue;
                        }
                    }
                } else {
                    jupyter::receive(socket).await?
                }
            } else {
                self.recover().await?;
                return Ok(Value::Null);
            };
            let tag = &event["metadata"]["colab_cli_journal"];
            if event["parent_header"]["msg_id"] != self.execution && tag["exec"] != self.execution {
                continue;
            }
            if let Some(cursor) = self.cursor {
                ensure!(
                    tag["ok"] != false,
                    Integrity("Remote execution journal failed")
                );
                let Some(sequence) = journal_seq(&event) else {
                    if event["header"]["msg_type"] == "colab_request" {
                        return Ok(event);
                    }
                    continue;
                };
                if sequence <= cursor {
                    continue;
                }
                if sequence > cursor + 1 {
                    ensure!(!replayed, Integrity("Execution journal has a sequence gap"));
                    self.socket = None;
                    continue;
                }
                self.cursor = Some(sequence);
            }
            return Ok(event);
        }
    }
}

pub async fn direct(
    jupyter: &Jupyter,
    kernel: &str,
    code: &str,
    output: Option<&Path>,
    mode: DirectMode,
    mut report: impl FnMut(&Value) -> Result<()>,
) -> Result<()> {
    let session = Uuid::new_v4().to_string();
    let id = Uuid::new_v4().to_string();
    let mut socket = jupyter.ready(kernel, &session).await?;
    let recoverable = mode == DirectMode::Recoverable;
    if recoverable {
        jupyter.install_journal(&mut socket, &session).await?;
    }
    let sent = jupyter::send(
        &mut socket,
        jupyter::execute(&session, &id, code, mode == DirectMode::Private),
    )
    .await;
    let socket = if recoverable && sent.is_err() {
        None
    } else {
        sent?;
        Some(socket)
    };
    let mut channel = DirectChannel {
        jupyter,
        kernel,
        session: &session,
        execution: &id,
        socket,
        cursor: recoverable.then_some(0),
        backlog: VecDeque::new(),
        reconnect_started: None,
        last_frame: Instant::now(),
    };
    let mut completion = Completion::default();
    let mut input: Option<(Value, Value, oneshot::Receiver<Result<String>>)> = None;
    let mut interrupted = false;
    let mut ordinal = 0;
    while !completion.finished() {
        tokio::select! {
            incoming = channel.next() => {
                let mut event = incoming?;
                if event.is_null() { continue; }
                if event["header"]["msg_type"] == "colab_request" {
                    bail!("Google credential requests are unsupported in this session");
                }
                if event["header"]["msg_type"] == "input_request" && input.is_none() {
                    let prompt = runtime::display(&event["content"]["prompt"]).to_owned();
                    let password = event["content"]["password"] == true;
                    let metadata = if event["metadata"]["colab_cli_input_guard"] == true {
                        json!({"colab_cli_input_request": event["header"]["msg_id"]})
                    } else { json!({}) };
                    input = Some((event["header"].clone(), metadata, prompt_input(prompt, password)));
                    continue;
                }
                if matches!(runtime::display(&event["header"]["msg_type"]), "stream" | "execute_result" | "display_data" | "error") {
                    if let Some(path) = output {
                        save_images(&mut event, path, &format!("{id}-{ordinal}"))?;
                        ordinal += 1;
                    }
                    report(&event)?;
                }
                completion.apply(&event);
            }
            _ = tokio::signal::ctrl_c() => {
                ensure!(!interrupted, "Execution detached");
                interrupted = true;
                jupyter.interrupt(kernel).await?;
            }
            answer = async { (&mut input.as_mut().unwrap().2).await }, if input.is_some() && channel.socket.is_some() => {
                let (header, metadata, _) = input.take().unwrap();
                let mut msg = jupyter::message(&session, &Uuid::new_v4().to_string(), "stdin", "input_reply", json!({"value": answer??}), metadata);
                msg["parent_header"] = header;
                jupyter::send(channel.socket.as_mut().unwrap(), msg).await?;
            }
        }
    }
    if recoverable {
        let _ = timeout(
            Duration::from_secs(3),
            jupyter.remove_journal(&session, &id),
        )
        .await;
    }
    ensure!(!completion.failed, "Kernel execution failed");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn persists_and_deduplicates_journal_records() {
        let dir = std::env::temp_dir().join(format!("colab-test-{}", Uuid::new_v4()));
        let store = Store { dir: dir.clone() };
        let id = store.reserve("pass".into(), dir.clone()).unwrap();
        let mut record = store.get(id).unwrap();
        record.recovery = Some(Recovery {
            kernel_id: "k".into(),
            session: "s".into(),
            message: "m".into(),
            journal: true,
            cursor: 0,
            completion: Completion::default(),
            pending: None,
            rendered: 0,
            generation: None,
        });
        let event = json!({"seq": 1, "parent_header": {"msg_id":"m"}, "header":{"msg_type":"stream"}, "content":{"name":"stdout", "text":"first"}});
        apply(&store, &mut record, event.clone()).unwrap();
        apply(&store, &mut record, event.clone()).unwrap();
        assert_eq!(store.get(id).unwrap().recovery.unwrap().cursor, 1);
        assert_eq!(store.outputs(id).unwrap(), vec![event.clone()]);
        store.output(&record, &event).unwrap();
        repair_log(&store, &mut record).unwrap();
        assert_eq!(store.outputs(id).unwrap().len(), 1);
        let mut gap = event;
        gap["seq"] = json!(3);
        assert!(apply(&store, &mut record, gap).is_err());
        fs::remove_dir_all(dir).unwrap();
    }
}
