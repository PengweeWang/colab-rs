use crate::{
    auth::{self, Kind},
    config::{Context, detach, read_json, write_json},
    execution::lock_file,
};
use anyhow::{Context as _, Result, bail, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use clap::{Args, Subcommand, ValueEnum};
use futures::stream::{self, StreamExt};
use reqwest::{Client, Method, RequestBuilder, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{env, fs, path::PathBuf, process::Command as Process, time::Duration};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep},
};
use url::Url;
use uuid::Uuid;

pub const PROXY_HEADER: &str = "X-Colab-Runtime-Proxy-Token";

#[derive(Subcommand)]
pub enum Command {
    /// Create a new runtime
    Create {
        #[arg(short, long)]
        accelerator: String,
        #[arg(short, long)]
        shape: Option<Shape>,
        #[arg(short = 'v', long)]
        runtime_version: Option<String>,
        #[arg(short, long, default_value = "python3")]
        kernel: Kernel,
        #[arg(short, long)]
        note: Option<String>,
    },
    /// List available accelerators and machine shapes
    Available,
    /// List available runtime environments
    Versions,
    /// List active runtimes
    List,
    /// Set the runtime note (an empty string clears it)
    Note {
        text: String,
        #[command(flatten)]
        target: Target,
    },
    /// Destroy a runtime
    Destroy(Target),
    /// Restart the kernel
    Restart(Target),
    /// Show RAM, disk and GPU usage
    Resources(Target),
}

#[derive(Args, Clone, Default)]
pub struct Target {
    #[arg(short, long)]
    pub endpoint: Option<String>,
}

#[derive(Clone, Copy, PartialEq, ValueEnum)]
pub enum Shape {
    Standard,
    HighRam,
}

#[derive(Clone, Copy, ValueEnum)]
pub enum Kernel {
    Python3,
    R,
    Julia,
}

impl Kernel {
    fn name(self) -> &'static str {
        match self {
            Self::Python3 => "python3",
            Self::R => "r",
            Self::Julia => "julia",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "UPPERCASE")]
enum Variant {
    Default,
    Gpu,
    Tpu,
}

impl Variant {
    fn from_api(value: &Value) -> Self {
        match (value.as_str(), value.as_i64()) {
            (Some("VARIANT_GPU" | "GPU"), _) | (_, Some(1)) => Self::Gpu,
            (Some("VARIANT_TPU" | "TPU"), _) | (_, Some(2)) => Self::Tpu,
            _ => Self::Default,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Default => "CPU",
            Self::Gpu => "GPU",
            Self::Tpu => "TPU",
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Server {
    pub id: Uuid,
    label: String,
    variant: Variant,
    #[serde(skip_serializing_if = "Option::is_none")]
    accelerator: Option<String>,
    pub endpoint: String,
    pub proxy_url: String,
    pub token: String,
    pub token_expiry: DateTime<Utc>,
    date_assigned: DateTime<Utc>,
    #[serde(default = "python")]
    pub kernel_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<String>,
}

fn python() -> String {
    "python3".into()
}

pub struct Api<'a> {
    pub http: Client,
    ctx: &'a Context,
    web: Url,
    gapi: Url,
    access: Mutex<Option<(String, Instant)>>,
}

impl<'a> Api<'a> {
    pub fn context(&self) -> &'a Context {
        self.ctx
    }

    pub fn new(ctx: &'a Context) -> Result<Self> {
        Kind::Colab.refresh_token(ctx)?;
        Ok(Self {
            ctx,
            http: auth::http()?,
            web: Url::parse(
                &env::var("COLAB_API_DOMAIN")
                    .unwrap_or_else(|_| "https://colab.research.google.com".into()),
            )?,
            gapi: Url::parse(
                &env::var("COLAB_GAPI_DOMAIN")
                    .unwrap_or_else(|_| "https://colab.pa.googleapis.com".into()),
            )?,
            access: Mutex::new(None),
        })
    }

    pub async fn access_token(&self) -> Result<String> {
        let mut cached = self.access.lock().await;
        if let Some((token, refresh_at)) = &*cached
            && Instant::now() < *refresh_at
        {
            return Ok(token.clone());
        }
        let value = Kind::Colab.tokens(self.ctx, &self.http).await?;
        let token = string(&value, "access_token")?.to_owned();
        let seconds = value["expires_in"]
            .as_u64()
            .unwrap_or(3600)
            .clamp(1, 86_400);
        let margin = (seconds / 2).min(60);
        *cached = Some((
            token.clone(),
            Instant::now() + Duration::from_secs(seconds - margin),
        ));
        Ok(token)
    }

    fn web_url(&self, path: &str) -> Result<Url> {
        let mut url = self.web.join(path)?;
        url.query_pairs_mut().append_pair("authuser", "0");
        Ok(url)
    }

    fn web_endpoint(&self, prefix: &str, endpoint: &str, suffix: &[&str]) -> Result<Url> {
        let mut url = self.web_url(prefix)?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("Invalid Colab base URL"))?
            .pop_if_empty()
            .push(endpoint)
            .extend(suffix.iter().copied());
        Ok(url)
    }

    fn request(&self, method: Method, url: Url) -> RequestBuilder {
        self.http
            .request(method, url)
            .header("Accept", "application/json")
            .header("User-Agent", "node")
            .header("X-Colab-Client-Agent", "vscode")
            .header("X-Colab-VS-Code-App-Name", "Visual Studio Code")
            .header("X-Colab-VS-Code-Extension-Version", "0.4.1")
    }

    async fn call(&self, request: RequestBuilder, bearer: bool) -> Result<Value> {
        if self.ctx.verbose
            && let Some(request) = request.try_clone().and_then(|request| request.build().ok())
        {
            eprintln!("[debug] {} {}", request.method(), request.url().path());
        }
        let request = if bearer {
            request.bearer_auth(self.access_token().await?)
        } else {
            request
        };
        response(request).await
    }

    async fn get(&self, path: &str) -> Result<Value> {
        self.call(self.request(Method::GET, self.gapi.join(path)?), true)
            .await
    }

    async fn assignments(&self) -> Result<Vec<Value>> {
        Ok(self.get("v1/assignments").await?["assignments"]
            .as_array()
            .cloned()
            .unwrap_or_default())
    }

    pub async fn refresh(&self, endpoint: &str, port: u16) -> Result<(String, String, u64)> {
        let mut url = self.gapi.join("v1/runtime-proxy-token")?;
        url.query_pairs_mut()
            .append_pair("endpoint", endpoint)
            .append_pair("port", &port.to_string());
        let info = self.call(self.request(Method::GET, url), true).await?;
        proxy_info(&info)
    }

    pub async fn keep_alive(&self, endpoint: &str) -> Result<()> {
        let url = self.web_endpoint("tun/m/", endpoint, &["keep-alive", ""])?;
        let request = self
            .request(Method::GET, url)
            .header("X-Colab-Tunnel", "Google")
            .bearer_auth(self.access_token().await?);
        request.send().await?.error_for_status()?;
        Ok(())
    }

    async fn action(&self, url: Url, parse: bool) -> Result<Value> {
        let init = self
            .call(self.request(Method::GET, url.clone()), true)
            .await?;
        let request = self
            .request(Method::POST, url)
            .header("X-Goog-Colab-Token", string(&init, "token")?);
        if parse {
            self.call(request, true).await
        } else {
            request
                .bearer_auth(self.access_token().await?)
                .send()
                .await?
                .error_for_status()?;
            Ok(Value::Null)
        }
    }

    pub async fn propagate(&self, endpoint: &str, auth_type: &str, dry_run: bool) -> Result<Value> {
        let mut url = self.web_endpoint("tun/m/credentials-propagation/", endpoint, &[])?;
        url.query_pairs_mut().extend_pairs([
            ("authtype", auth_type),
            ("version", "2"),
            ("dryrun", if dry_run { "true" } else { "false" }),
            ("propagate", "true"),
            ("record", "false"),
        ]);
        self.action(url, true).await
    }

    pub async fn target(&self, target: &Target) -> Result<Server> {
        let servers = list(self.ctx);
        if let Some(endpoint) = &target.endpoint {
            return servers.into_iter().find(|server| &server.endpoint == endpoint)
                .with_context(|| format!("No local record for endpoint {endpoint}. Run 'colab runtime list' to see active runtimes."));
        }
        let server = servers
            .into_iter()
            .max_by_key(|server| server.date_assigned)
            .context("No runtime found. Create one first with 'colab runtime create'.")?;
        let assignments = self.assignments().await?;
        if assignments
            .iter()
            .any(|item| item["endpoint"].as_str() == Some(&server.endpoint))
        {
            return Ok(server);
        }
        change(self.ctx, |servers| {
            servers.retain(|item| item.id != server.id);
            Ok(())
        })?;
        let active = assignments
            .iter()
            .filter_map(|item| item["endpoint"].as_str())
            .collect::<Vec<_>>();
        if active.is_empty() {
            bail!(
                "Runtime {} is no longer active (stale local record removed). No active runtimes. Create one with 'colab runtime create'.",
                server.endpoint
            );
        }
        bail!(
            "Runtime {} is no longer active (stale local record removed). Active runtimes: {}. Use --endpoint to specify.",
            server.endpoint,
            active.join(", ")
        );
    }

    pub async fn ready_server(&self, mut server: Server) -> Result<Server> {
        if server.token_expiry <= Utc::now() + chrono::TimeDelta::seconds(60) {
            if let Some(stored) = list(self.ctx)
                .into_iter()
                .find(|item| item.id == server.id && item.token_expiry > server.token_expiry)
            {
                return Ok(stored);
            }
            let (url, token, ttl) = self.refresh(&server.endpoint, 8080).await?;
            server.proxy_url = url;
            server.token = token;
            server.token_expiry = expires(ttl);
            change(self.ctx, |servers| {
                if let Some(existing) = servers
                    .iter_mut()
                    .find(|item| item.id == server.id && item.token_expiry < server.token_expiry)
                {
                    existing.proxy_url.clone_from(&server.proxy_url);
                    existing.token.clone_from(&server.token);
                    existing.token_expiry = server.token_expiry;
                }
                Ok(())
            })?;
        }
        Ok(server)
    }
}

fn start_lifecycle(ctx: &Context, id: Uuid) -> Result<()> {
    fs::create_dir_all(&ctx.root)?;
    detach(&mut Process::new(env::current_exe()?))
        .arg("runtime-worker")
        .arg(id.to_string())
        .spawn()?;
    Ok(())
}

pub async fn worker(ctx: &Context, id: Uuid) -> Result<()> {
    let lease = lock_file(&ctx.root.join(format!("rust-runtime-{id}.lock")))?;
    if lease.try_lock().is_err() {
        return Ok(());
    }
    let api = Api::new(ctx)?;
    let mut next_keep_alive = Instant::now();
    let mut next_refresh_attempt = Instant::now();
    while let Some(server) = list(ctx).into_iter().find(|server| server.id == id) {
        if Kind::Colab.refresh_token(ctx).is_err() {
            return Ok(());
        }
        let now = Instant::now();
        if now >= next_keep_alive {
            let keep_alive = api.keep_alive(&server.endpoint).await;
            if let Err(error) = keep_alive {
                if released(&error) {
                    return remove(ctx, id);
                }
                next_keep_alive = now + Duration::from_secs(30);
            } else {
                next_keep_alive = now + Duration::from_secs(300);
            }
        }
        if now >= next_refresh_attempt
            && server.token_expiry <= Utc::now() + chrono::TimeDelta::seconds(60)
        {
            if let Err(error) = api.ready_server(server).await
                && released(&error)
            {
                return remove(ctx, id);
            }
            next_refresh_attempt = now + Duration::from_secs(30);
        }
        sleep(Duration::from_secs(2)).await;
    }
    Ok(())
}

fn remove(ctx: &Context, id: Uuid) -> Result<()> {
    change(ctx, |servers| {
        servers.retain(|server| server.id != id);
        Ok(())
    })
}

pub fn released(error: &anyhow::Error) -> bool {
    status(error, StatusCode::NOT_FOUND) || status(error, StatusCode::GONE)
}

pub async fn response(request: RequestBuilder) -> Result<Value> {
    let response = request
        .send()
        .await
        .map_err(reqwest::Error::without_url)?
        .error_for_status()
        .map_err(reqwest::Error::without_url)?;
    let body = response.text().await.map_err(reqwest::Error::without_url)?;
    if body.is_empty() {
        return Ok(Value::Null);
    }
    serde_json::from_str(body.strip_prefix(")]}'\n").unwrap_or(&body))
        .context("Invalid JSON response")
}

pub fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .with_context(|| format!("Response missing {key}"))
}

fn proxy_info(value: &Value) -> Result<(String, String, u64)> {
    let ttl = value["tokenExpiresInSeconds"]
        .as_u64()
        .or_else(|| value["tokenTtl"].as_str()?.strip_suffix('s')?.parse().ok())
        .filter(|ttl| (1..=31_536_000).contains(ttl))
        .unwrap_or(3600);
    Ok((
        string(value, "url")?.to_owned(),
        string(value, "token")?.to_owned(),
        ttl,
    ))
}

fn expires(seconds: u64) -> DateTime<Utc> {
    Utc::now() + chrono::TimeDelta::seconds(seconds as i64)
}
fn iso(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn path(ctx: &Context) -> PathBuf {
    ctx.profile_dir().join("servers.json")
}

pub fn list(ctx: &Context) -> Vec<Server> {
    read_json(&path(ctx)).unwrap_or_default()
}

fn change(ctx: &Context, update: impl FnOnce(&mut Vec<Server>) -> Result<()>) -> Result<()> {
    let path = path(ctx);
    fs::create_dir_all(ctx.profile_dir())?;
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path.with_extension("lock"))?;
    lock.lock()?;
    let mut servers: Vec<Server> = match fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes).context("Invalid servers.json")?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(error) => return Err(error.into()),
    };
    update(&mut servers)?;
    write_json(&path, &servers)
}

fn normalize_note(raw: &str) -> Result<String> {
    let note: String = raw
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .filter(|ch| !ch.is_control())
        .collect::<String>()
        .trim()
        .into();
    ensure!(!note.is_empty(), "Note must not be empty.");
    ensure!(
        note.chars().count() <= 200,
        "Note must be at most 200 characters."
    );
    Ok(note)
}

fn accelerator(raw: &str) -> Result<(Variant, Option<String>)> {
    let value = raw.to_ascii_uppercase();
    let value = value.trim();
    let model = value
        .strip_suffix(" GPU")
        .or_else(|| value.strip_suffix(" TPU"))
        .unwrap_or(value);
    let model: String = model
        .chars()
        .filter(|ch| !ch.is_whitespace() && *ch != '-')
        .collect();
    match model.as_str() {
        "CPU" => Ok((Variant::Default, None)),
        "H100" | "G4" | "A100" | "L4" | "T4" => Ok((Variant::Gpu, Some(model))),
        "V6E1" | "V5E1" => Ok((Variant::Tpu, Some(model))),
        _ => bail!(
            "Unknown accelerator: {raw}. Use one of: CPU, H100, G4, A100, L4, T4, v6e-1, v5e-1."
        ),
    }
}

fn high_ram(model: &str) -> bool {
    matches!(model, "H100" | "G4" | "L4" | "V28" | "V5E1" | "V6E1")
}

fn tier(value: &Value) -> &'static str {
    match value["subscriptionTier"].as_str() {
        Some("SUBSCRIPTION_TIER_PRO") => "Colab Pro",
        Some("SUBSCRIPTION_TIER_PRO_PLUS") => "Colab Pro+",
        _ => "Free",
    }
}

pub async fn run(ctx: &Context, command: Command) -> Result<()> {
    let api = Api::new(ctx)?;
    match command {
        Command::Create {
            accelerator: requested,
            shape,
            runtime_version,
            kernel,
            note,
        } => {
            let (variant, model) = accelerator(&requested)?;
            let note = note.map(|raw| normalize_note(&raw)).transpose()?;
            let only_high = model.as_deref().is_some_and(high_ram);
            ensure!(
                !(only_high && shape == Some(Shape::Standard)),
                "{} {} only supports High-RAM. Use --shape high-ram or omit --shape.",
                variant.name(),
                model.as_deref().unwrap_or("")
            );
            let id = Uuid::new_v4();
            let mut url = api.web_url("tun/m/assign")?;
            {
                let mut query = url.query_pairs_mut();
                query.append_pair(
                    "nbh",
                    &format!("{}........", id.to_string().replace('-', "_")),
                );
                if let Some(model) = &model {
                    query
                        .append_pair("variant", variant.name())
                        .append_pair("accelerator", model);
                }
                if !only_high && shape == Some(Shape::HighRam) {
                    query.append_pair("shape", "hm");
                }
                if let Some(version) = runtime_version
                    .as_deref()
                    .filter(|version| !version.is_empty())
                {
                    query.append_pair("runtime_version_label", version);
                }
            }
            let init = api
                .call(api.request(Method::GET, url.clone()), true)
                .await?;
            let assignment = if let Some(token) = init["token"].as_str() {
                ensure!(
                    init["p"] != true,
                    "Colab requested reCAPTCHA before assigning this runtime"
                );
                let result = api
                    .call(
                        api.request(Method::POST, url)
                            .header("X-Goog-Colab-Token", token),
                        true,
                    )
                    .await;
                match result {
                    Ok(assignment) => assignment,
                    Err(error) if status(&error, StatusCode::PRECONDITION_FAILED) => {
                        bail!("Colab refused another assignment (412). Check your active runtimes.")
                    }
                    Err(error) if status(&error, StatusCode::SERVICE_UNAVAILABLE) => {
                        bail!("Requested accelerator {requested:?} is unavailable (503).")
                    }
                    Err(error) => return Err(error),
                }
            } else {
                init
            };
            match assignment["outcome"].as_i64() {
                Some(1 | 2) => bail!("You have insufficient quota to assign this server."),
                Some(5) => bail!("This account has been blocked from accessing Colab servers."),
                _ => (),
            }
            let assigned = Variant::from_api(&assignment["variant"]);
            let assigned_model = assignment["accelerator"]
                .as_str()
                .map(str::to_ascii_uppercase)
                .or(model);
            let suffix = assigned_model
                .as_deref()
                .filter(|name| *name != "NONE")
                .map_or_else(String::new, |name| format!(" {name}"));
            let (proxy_url, token, ttl) = proxy_info(&assignment["runtimeProxyInfo"])?;
            let server = Server {
                id,
                label: format!("Colab {}{suffix}", assigned.name()),
                variant: assigned,
                accelerator: assigned_model,
                endpoint: string(&assignment, "endpoint")?.to_owned(),
                proxy_url,
                token,
                token_expiry: expires(ttl),
                date_assigned: Utc::now(),
                kernel_name: kernel.name().into(),
                note,
            };
            change(ctx, |servers| {
                servers.push(server.clone());
                Ok(())
            })?;
            if let Err(error) = start_lifecycle(ctx, id) {
                eprintln!("Could not start runtime keep-alive: {error:#}");
            }
            let mut output = json!({"command": "runtime.create", "label": server.label, "endpoint": server.endpoint, "kernelName": server.kernel_name});
            if let Some(note) = &server.note {
                output["note"] = json!(note);
            }
            ctx.output(output, || {
                println!(
                    "Runtime created: {} (endpoint: {})",
                    server.label, server.endpoint
                )
            });
        }
        Command::List => {
            let assignments = api.assignments().await?;
            let local = list(ctx);
            let runtimes: Vec<_> = stream::iter(assignments.iter())
                .map(|item| {
                    let api = &api;
                    let local = &local;
                    async move { describe(api, local, item).await }
                })
                .buffered(8)
                .collect()
                .await;
            ctx.output(
                json!({"command": "runtime.list", "runtimes": runtimes}),
                || {
                    if runtimes.is_empty() {
                        println!("No active runtimes.");
                    }
                    for item in &runtimes {
                        let note = item["note"]
                            .as_str()
                            .map_or_else(String::new, |note| format!(" - note: {note}"));
                        println!(
                            "  {} {} ({}) - {}{note}",
                            display(&item["type"]),
                            display(&item["accelerator"]),
                            display(&item["shape"]),
                            display(&item["endpoint"])
                        );
                    }
                },
            );
        }
        Command::Available => {
            let info = api.get("v1/user-info").await?;
            let options = available(&info);
            ctx.output(
                json!({"command": "runtime.available", "options": options}),
                || {
                    for item in &options {
                        let shapes = item["shapes"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .map(display)
                            .collect::<Vec<_>>()
                            .join(", ");
                        println!("  {} ({shapes})", display(&item["label"]));
                    }
                },
            );
        }
        Command::Versions => {
            let result = api
                .call(
                    api.request(Method::GET, api.web_url("vscode/experiment-state")?),
                    false,
                )
                .await?;
            let versions: Vec<_> = result["experiments"]["runtime_version_names"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(|version| json!({"version": version, "info": version_info(version)}))
                .collect();
            ctx.output(
                json!({"command": "runtime.versions", "versions": versions}),
                || {
                    if versions.is_empty() {
                        println!("No runtime versions available.");
                    }
                    for version in &versions {
                        println!("  {}", display(&version["version"]));
                        if let Some(info) = version["info"].as_object() {
                            for (key, value) in info.iter().filter(|(key, _)| *key != "label") {
                                println!("    {key}: {}", display(value));
                            }
                        }
                    }
                },
            );
        }
        Command::Note { text, target } => {
            let note = (!text.is_empty())
                .then(|| normalize_note(&text))
                .transpose()?;
            let server = api.target(&target).await?;
            change(ctx, |servers| {
                servers
                    .iter_mut()
                    .find(|item| item.id == server.id)
                    .context("Runtime record disappeared")?
                    .note
                    .clone_from(&note);
                Ok(())
            })?;
            let mut output = json!({"command": "runtime.note", "endpoint": server.endpoint});
            if let Some(note) = &note {
                output["note"] = json!(note);
            }
            ctx.output(output, || match note {
                Some(note) => println!("Note set on {}: {note}", server.endpoint),
                None => println!("Note cleared on {}", server.endpoint),
            });
        }
        Command::Destroy(target) => {
            let endpoint = match target.endpoint {
                Some(endpoint) => endpoint,
                None => api.target(&target).await?.endpoint,
            };
            let url = api.web_endpoint("tun/m/unassign/", &endpoint, &[])?;
            if let Err(error) = api.action(url, false).await
                && !status(&error, StatusCode::NOT_FOUND)
            {
                return Err(error);
            }
            change(ctx, |servers| {
                servers.retain(|item| item.endpoint != endpoint);
                Ok(())
            })?;
            ctx.output(
                json!({"command": "runtime.destroy", "endpoint": endpoint}),
                || println!("Runtime destroyed: {endpoint}"),
            );
        }
        Command::Restart(target) => {
            let server = api.ready_server(api.target(&target).await?).await?;
            let kernels = response(proxy_request(
                &api.http,
                &server,
                Method::GET,
                "api/kernels",
            )?)
            .await?;
            let kernels = kernels.as_array().context("Invalid Jupyter kernel list")?;
            let name = if server.kernel_name == "r" {
                "ir"
            } else {
                &server.kernel_name
            };
            let kernel = kernels
                .iter()
                .find(|kernel| kernel["name"] == name)
                .or_else(|| kernels.first())
                .context("No kernel session to restart")?;
            response(proxy_request(
                &api.http,
                &server,
                Method::POST,
                &format!("api/kernels/{}/restart", string(kernel, "id")?),
            )?)
            .await?;
            ctx.output(
                json!({"command":"runtime.restart", "endpoint": server.endpoint}),
                || println!("Kernel restarted"),
            );
        }
        Command::Resources(target) => {
            let server = api.ready_server(api.target(&target).await?).await?;
            let data = response(
                proxy_request(&api.http, &server, Method::GET, "api/colab/resources")?
                    .bearer_auth(api.access_token().await?),
            )
            .await?;
            resources(ctx, &server.endpoint, data);
        }
    }
    Ok(())
}

pub fn status(error: &anyhow::Error, expected: StatusCode) -> bool {
    error
        .downcast_ref::<reqwest::Error>()
        .and_then(reqwest::Error::status)
        == Some(expected)
}

pub fn proxy_request(
    client: &Client,
    server: &Server,
    method: Method,
    path: &str,
) -> Result<RequestBuilder> {
    let url = Url::parse(&format!("{}/", server.proxy_url.trim_end_matches('/')))?.join(path)?;
    Ok(client
        .request(method, url)
        .header(PROXY_HEADER, &server.token)
        .header("X-Colab-Client-Agent", "vscode"))
}

async fn describe(api: &Api<'_>, local: &[Server], item: &Value) -> Value {
    let endpoint = display(&item["endpoint"]);
    let server = local.iter().find(|server| server.endpoint == endpoint);
    let model = display(&item["accelerator"]).to_ascii_uppercase();
    let high = high_ram(&model) || item["machineShape"] == "SHAPE_HIGH_MEM";
    let mut data = json!({"type": Variant::from_api(&item["variant"]).name(), "shape": if high { "High-RAM" } else { "Standard" }, "endpoint": endpoint});
    if !model.is_empty() && model != "NONE" {
        data["accelerator"] = json!(model);
    }
    let remote = async {
        let (url, token, _) = proxy_info(&item["runtimeProxyInfo"])?;
        let url = Url::parse(&format!("{}/", url.trim_end_matches('/')))?.join("api/status")?;
        let value = response(
            api.request(Method::GET, url)
                .header(PROXY_HEADER, token)
                .bearer_auth(api.access_token().await?)
                .timeout(Duration::from_secs(5)),
        )
        .await?;
        Ok::<_, anyhow::Error>(string(&value, "started")?.parse::<DateTime<Utc>>()?)
    }
    .await
    .ok();
    if let Some(date) = remote.or_else(|| server.map(|server| server.date_assigned)) {
        data["createdAt"] = json!(iso(date));
    }
    if let Some(note) = server.and_then(|server| server.note.as_ref()) {
        data["note"] = json!(note);
    }
    data
}

fn available(info: &Value) -> Vec<Value> {
    let mut models = std::collections::BTreeSet::new();
    for group in info["eligibleAccelerators"]
        .as_array()
        .into_iter()
        .flatten()
    {
        let variant = Variant::from_api(&group["variant"]);
        for model in group["models"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            if variant != Variant::Default {
                models.insert((variant, model.to_ascii_uppercase()));
            }
        }
    }
    let mut ordered = vec![(Variant::Default, String::new())];
    for model in ["H100", "G4", "A100", "L4", "T4", "V6E1", "V5E1"] {
        let variant = if model.starts_with('V') {
            Variant::Tpu
        } else {
            Variant::Gpu
        };
        let entry = (variant, model.to_owned());
        if models.remove(&entry) {
            ordered.push(entry);
        }
    }
    ordered.extend(models);
    ordered
        .into_iter()
        .map(|(variant, model)| {
            let name = match model.as_str() {
                "V6E1" => "v6e-1".into(),
                "V5E1" => "v5e-1".into(),
                _ if variant == Variant::Tpu => model.to_ascii_lowercase(),
                _ => model.clone(),
            };
            let shapes = if high_ram(&model) {
                vec!["High-RAM"]
            } else if tier(info) != "Free" {
                vec!["Standard", "High-RAM"]
            } else {
                vec!["Standard"]
            };
            let label = if model.is_empty() {
                "CPU".into()
            } else {
                format!("{} {name}", variant.name())
            };
            let mut data = json!({"label": label, "variant": variant, "shapes": shapes});
            if !model.is_empty() {
                data["accelerator"] = json!(model);
            }
            data
        })
        .collect()
}

fn version_info(version: &str) -> Value {
    let r451 = "4.5.1 (2025-06-13) -- \"Great Square Root\"";
    let (ubuntu, python, torch, jax, tf, r, julia) = match version {
        "2026.07" => (
            "22.04.5",
            "3.12.13",
            "2.11.0",
            "0.7.2",
            "2.20.0",
            "4.6.0 (2026-04-24) -- \"Because it was There\"",
            "1.12.6",
        ),
        "2026.04" => (
            "22.04.5",
            "3.12.13",
            "2.10.0",
            "0.7.2",
            "2.19.0",
            "4.5.3 (2026-03-11) -- \"Reassured Reassurer\"",
            "1.11.5",
        ),
        "2026.01" => (
            "22.04.5",
            "3.12.12",
            "2.9.0",
            "0.7.2",
            "2.19.0",
            "4.5.2 (2025-10-31) -- \"[Not] Part in a Rumble\"",
            "1.11.5",
        ),
        "2025.10" => (
            "22.04.4", "3.12.12", "2.8.0", "0.5.3", "2.19.0", r451, "1.11.5",
        ),
        "2025.07" => (
            "22.04.04", "3.11.13", "2.6.0", "0.5.2", "2.18.0", r451, "1.10.9",
        ),
        _ => return Value::Null,
    };
    json!({"label": version, "ubuntu": format!("{ubuntu} LTS"), "python": python, "numpy": "2.0.2",
        "pytorch": torch, "jax": jax, "tensorflow": format!("{tf} (not included in TPU runtimes)"), "r": r, "julia": julia})
}

pub fn display(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

pub async fn usage(ctx: &Context) -> Result<()> {
    let api = Api::new(ctx)?;
    let result = api
        .get("v1/user-info?get_ccu_consumption_info=true")
        .await?;
    let tier = tier(&result);
    let rate = result["consumptionRateHourly"]
        .as_f64()
        .context("Missing consumption rate")?;
    let mut output =
        json!({"command": "usage", "subscriptionTier": tier, "consumptionRateHourly": rate});
    if tier != "Free" {
        output["paidComputeUnitsBalance"] = result["paidComputeUnitsBalance"].clone();
    } else if let Some(info) = result["freeCcuQuotaInfo"].as_object() {
        let mut quota = json!({});
        if let Some(tokens) = info
            .get("remainingTokens")
            .and_then(Value::as_str)
            .and_then(|value| value.parse::<i64>().ok())
        {
            quota["remainingCcu"] = json!(tokens as f64 / 1000.0);
        }
        if let Some(date) = info
            .get("nextRefillTimestampSec")
            .and_then(Value::as_i64)
            .and_then(|seconds| DateTime::from_timestamp(seconds, 0))
        {
            quota["nextRefillDate"] = json!(iso(date));
        }
        output["freeCcuQuotaInfo"] = quota;
    }
    ctx.output(&output, || {
        println!("Subscription: {tier}\nConsumption rate: {rate:.4} CCU/hr");
        if let Some(balance) = output["paidComputeUnitsBalance"].as_f64() {
            println!("Paid CCU balance: {balance:.4} CCU");
        }
        if let Some(free) = output["freeCcuQuotaInfo"]["remainingCcu"].as_f64() {
            println!("Free CCU remaining: {free:.4} CCU");
        }
        if let Some(date) = output["freeCcuQuotaInfo"]["nextRefillDate"].as_str() {
            println!("Next refill: {date}");
        }
    });
    Ok(())
}

pub fn resources(ctx: &Context, endpoint: &str, mut data: Value) {
    defaults(&mut data["memory"], &["totalBytes", "freeBytes"]);
    if !data["disks"].is_array() {
        data["disks"] = json!([]);
    }
    if !data["gpus"].is_array() {
        data["gpus"] = json!([]);
    }
    for disk in data["disks"].as_array_mut().unwrap() {
        defaults(&mut disk["filesystem"], &["totalBytes", "usedBytes"]);
    }
    for gpu in data["gpus"].as_array_mut().unwrap() {
        defaults(gpu, &["memoryUsedBytes", "memoryTotalBytes"]);
    }
    data["command"] = json!("runtime.resources");
    data["endpoint"] = json!(endpoint);
    ctx.output(&data, || {
        let memory = &data["memory"];
        let total = number(memory, "totalBytes");
        show_usage(
            "RAM",
            total.saturating_sub(number(memory, "freeBytes")),
            total,
        );
        for disk in data["disks"].as_array().unwrap() {
            let disk = &disk["filesystem"];
            show_usage(
                disk["label"].as_str().unwrap_or("Disk"),
                number(disk, "usedBytes"),
                number(disk, "totalBytes"),
            );
        }
        for gpu in data["gpus"].as_array().unwrap() {
            show_usage(
                gpu["name"].as_str().unwrap_or("GPU"),
                number(gpu, "memoryUsedBytes"),
                number(gpu, "memoryTotalBytes"),
            );
        }
    });
}

fn defaults(value: &mut Value, keys: &[&str]) {
    if !value.is_object() {
        *value = json!({});
    }
    for key in keys {
        if value[*key].is_null() {
            value[*key] = json!(0);
        }
    }
}

fn number(value: &Value, key: &str) -> u64 {
    value[key].as_u64().unwrap_or_default()
}

fn show_usage(label: &str, used: u64, total: u64) {
    let pct = if total == 0 {
        0.0
    } else {
        used as f64 * 100.0 / total as f64
    };
    println!("  {label}: {} / {} ({pct:.1}%)", bytes(used), bytes(total));
}

pub fn bytes(count: u64) -> String {
    if count == 0 {
        return "0 B".into();
    }
    let exponent = ((63 - count.leading_zeros()) / 10).min(4);
    let unit = ["B", "KB", "MB", "GB", "TB"][exponent as usize];
    format!(
        "{:.1} {unit}",
        count as f64 / (1_u64 << (exponent * 10)) as f64
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_accelerators_notes_and_expiry() {
        assert_eq!(
            accelerator(" V6e-1 TPU ").unwrap(),
            (Variant::Tpu, Some("V6E1".into()))
        );
        assert!(accelerator("P100").is_err());
        assert_eq!(
            normalize_note(" test \n\u{1b}hello   world ").unwrap(),
            "test hello world"
        );
        assert!(normalize_note(&"😺".repeat(201)).is_err());
        assert!(normalize_note(" \u{1} ").is_err());
        assert_eq!(
            proxy_info(&json!({"url":"https://x","token":"test","tokenTtl":"73s"}))
                .unwrap()
                .2,
            73
        );
    }

    #[test]
    fn available_matches_account_and_high_ram_semantics() {
        let options = available(&json!({
            "subscriptionTier": "SUBSCRIPTION_TIER_NONE",
            "eligibleAccelerators": [{"variant": "VARIANT_GPU", "models": ["t4", "l4"]}]
        }));
        assert_eq!(
            options[0],
            json!({"label": "CPU", "variant": "DEFAULT", "shapes": ["Standard"]})
        );
        assert_eq!(options[1]["shapes"], json!(["High-RAM"]));
        assert_eq!(options[2]["accelerator"], "T4");
    }
}
