use crate::{
    auth, background,
    config::{Context, read_json, write_json},
    execution::lock_file,
    runtime::{self, Api, Target},
};
use anyhow::{Context as _, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use clap::Subcommand;
use futures::TryStreamExt;
use http_body_util::{BodyExt, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{
    HeaderMap, Request, Response, StatusCode, Version,
    body::{Frame, Incoming},
    header,
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use reqwest::Client;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{convert::Infallible, fs, path::PathBuf, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpListener,
    sync::RwLock,
    time::{Instant, interval, timeout},
};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
use url::Url;
use uuid::Uuid;

#[derive(Subcommand)]
pub enum Command {
    /// Forward REMOTE, LOCAL:REMOTE, or HOST:LOCAL:REMOTE
    Create {
        spec: String,
        #[command(flatten)]
        target: Target,
        #[arg(long)]
        tls: bool,
    },
    /// List active port forwards
    List(Target),
    /// Close a forward by ID, or close all
    Close {
        id: Option<u64>,
        #[command(flatten)]
        target: Target,
        #[arg(long, conflicts_with = "id")]
        all: bool,
    },
}

#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Spec {
    local_host: String,
    local_port: u16,
    remote_port: u16,
}

impl Spec {
    pub fn parse(raw: &str) -> Result<Self> {
        let (host, rest) = if let Some(value) = raw.strip_prefix('[') {
            let (host, rest) = value
                .split_once("]:")
                .context("Invalid bracketed IPv6 host")?;
            host.parse::<std::net::Ipv6Addr>()
                .context("Invalid IPv6 host")?;
            (host, rest)
        } else if raw.matches(':').count() == 2 {
            raw.split_once(':').unwrap()
        } else {
            ("127.0.0.1", raw)
        };
        ensure!(!host.is_empty(), "Forward host cannot be empty");
        let (local, remote) = rest.split_once(':').unwrap_or((rest, rest));
        let port = |value: &str| -> Result<u16> {
            value
                .parse::<u16>()
                .ok()
                .filter(|port| *port > 0)
                .with_context(|| format!("Invalid port {value:?} (must be 1-65535)"))
        };
        Ok(Self {
            local_host: host.to_owned(),
            local_port: port(local)?,
            remote_port: port(remote)?,
        })
    }

    fn address(&self, tls: bool) -> String {
        let host = if self.local_host.contains(':') {
            format!("[{}]", self.local_host)
        } else {
            self.local_host.clone()
        };
        format!(
            "{}://{host}:{}",
            if tls { "https" } else { "http" },
            self.local_port
        )
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Record {
    id: u64,
    #[serde(flatten)]
    spec: Spec,
    tls: bool,
    started_at: DateTime<Utc>,
    proxy_url: String,
}

fn parent(ctx: &Context, server: Uuid) -> PathBuf {
    ctx.root.join(format!("rust-forwards-{server}"))
}

pub async fn run(ctx: &Context, command: Command) -> Result<()> {
    let api = Api::new(ctx)?;
    let target = match &command {
        Command::Create { target, .. } | Command::List(target) | Command::Close { target, .. } => {
            target
        }
    };
    let server = api.target(target).await?;
    let root = parent(ctx, server.id);
    match command {
        Command::Create { spec, tls, .. } => {
            let spec = Spec::parse(&spec)?;
            let id = background::next_id(&root, "counter")?;
            let dir = root.join(id.to_string());
            fs::create_dir_all(&dir)?;
            write_json(&dir.join("spec.json"), &json!({"spec":spec,"tls":tls}))?;
            let args = vec![
                "forward-worker".into(),
                server.id.to_string(),
                id.to_string(),
            ];
            let output: Value =
                background::start(&args, &dir.join("ready.json"), Duration::from_secs(35)).await?;
            if let Some(error) = output["error"].as_str() {
                bail!("{error}");
            }
            ctx.output(&output, || {
                println!(
                    "[#{id}] bind {} → runtime:{}",
                    spec.address(tls),
                    spec.remote_port
                );
                println!("proxy: {}", runtime::display(&output["proxyUrl"]));
            });
        }
        Command::List(_) => {
            let sessions = records(&root)?;
            ctx.output(json!({"sessions": sessions}), || {
                if sessions.is_empty() {
                    println!("No port forwards.");
                } else {
                    println!("ID\tHOST\tLOCAL\tREMOTE\tTLS\tSTARTED\tPROXY_URL");
                    for session in &sessions {
                        let spec = &session.spec;
                        println!(
                            "{}\t{}\t{}\t{}\t{}\t{}\t{}",
                            session.id,
                            spec.local_host,
                            spec.local_port,
                            spec.remote_port,
                            if session.tls { "yes" } else { "no" },
                            session.started_at,
                            session.proxy_url
                        );
                    }
                }
            });
        }
        Command::Close { id, all, .. } => {
            ensure!(
                all || id.is_some_and(|id| id > 0),
                "Provide a forward ID or --all"
            );
            let sessions = records(&root)?;
            let mut closed = Vec::new();
            let mut waiting = Vec::new();
            for item in sessions
                .into_iter()
                .filter(|item| all || Some(item.id) == id)
            {
                let dir = root.join(item.id.to_string());
                write_json(&dir.join("stop"), &true)?;
                waiting.push((item.id, dir));
            }
            for (id, dir) in waiting {
                timeout(Duration::from_secs(12), async {
                    while background::running(&dir.join("lease"))? {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Ok::<_, anyhow::Error>(())
                })
                .await
                .with_context(|| format!("Timed out closing forward {id}"))??;
                closed.push(id);
            }
            ctx.output(json!({"closed":closed}), || {
                if closed.is_empty() {
                    println!("Nothing to close.");
                } else {
                    println!(
                        "Closed {}: {}",
                        if closed.len() == 1 {
                            "forward"
                        } else {
                            "forwards"
                        },
                        closed
                            .iter()
                            .map(u64::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    );
                }
            });
        }
    }
    Ok(())
}

fn records(root: &std::path::Path) -> Result<Vec<Record>> {
    let mut result = Vec::new();
    for entry in fs::read_dir(root).into_iter().flatten().flatten() {
        let path = entry.path();
        if let Some(record) = read_json::<Record>(&path.join("record.json")) {
            if background::running(&path.join("lease"))? {
                result.push(record);
            }
        }
    }
    result.sort_by_key(|record| record.id);
    Ok(result)
}

#[derive(Deserialize)]
struct WorkerSpec {
    spec: Spec,
    tls: bool,
}

pub async fn worker(ctx: &Context, server_id: Uuid, id: u64) -> Result<()> {
    let dir = parent(ctx, server_id).join(id.to_string());
    let lease = lock_file(&dir.join("lease"))?;
    if lease.try_lock().is_err() {
        return Ok(());
    }
    let ready = dir.join("ready.json");
    let result = async {
        let data: WorkerSpec = read_json(&dir.join("spec.json")).context("Missing forward configuration")?;
        let api = Api::new(ctx)?;
        let server = runtime::list(ctx).into_iter().find(|server| server.id == server_id).context("Runtime was removed")?;
        let (proxy_url, token, ttl) = api.refresh(&server.endpoint, data.spec.remote_port).await?;
        let proxy = Arc::new(RwLock::new(Upstream::new(&proxy_url, Some(token))?));
        let tls = if data.tls { Some(tls(ctx)?) } else { None };
        let listener = bind(&data.spec).await?;
        let record = Record { id, spec: data.spec, tls: data.tls, started_at: Utc::now(), proxy_url };
        write_json(&dir.join("record.json"), &record)?;
        let mut info = serde_json::to_value(&record)?;
        info.as_object_mut().unwrap().remove("startedAt");
        write_json(&ready, &info)?;
        let mut next_token = Instant::now() + refresh_delay(ttl);
        let mut maintenance = interval(Duration::from_millis(250));
        let proxy_loop = serve(listener, proxy.clone(), tls);
        tokio::pin!(proxy_loop);
        loop {
            tokio::select! {
                result = &mut proxy_loop => return result,
                _ = maintenance.tick() => {
                    if dir.join("stop").exists() || !runtime::list(ctx).iter().any(|server| server.id == server_id) { return Ok(()); }
                    if Instant::now() >= next_token {
                        match timeout(Duration::from_secs(8), api.refresh(&server.endpoint, record.spec.remote_port)).await {
                            Ok(Ok((url, token, ttl))) => {
                                *proxy.write().await = Upstream::new(&url, Some(token))?;
                                let mut stored: Record = read_json(&dir.join("record.json")).context("Missing forward record")?;
                                stored.proxy_url = url;
                                write_json(&dir.join("record.json"), &stored)?;
                                next_token = Instant::now() + refresh_delay(ttl);
                            }
                            Ok(Err(error)) if runtime::status(&error, StatusCode::NOT_FOUND) || runtime::status(&error, StatusCode::GONE) => return Ok(()),
                            _ => next_token = Instant::now() + Duration::from_secs(5),
                        }
                    }
                }
            }
        }
    }.await;
    if let Err(error) = &result {
        if !ready.exists() {
            write_json(&ready, &json!({"error":format!("{error:#}")}))?;
        }
    }
    result
}

fn refresh_delay(ttl: u64) -> Duration {
    Duration::from_secs(if ttl > 120 {
        ttl - 60
    } else {
        (ttl / 2).max(1)
    })
}

pub async fn foreground(ctx: &Context, spec: Spec, base: &Url, use_tls: bool) -> Result<()> {
    let target = base.join(&format!("proxy/{}/", spec.remote_port))?;
    let upstream = Arc::new(RwLock::new(Upstream::new(target.as_str(), None)?));
    let tls = if use_tls { Some(tls(ctx)?) } else { None };
    let listener = bind(&spec).await?;
    let mut output = serde_json::to_value(&spec)?;
    output["tls"] = json!(use_tls);
    output["foreground"] = json!(true);
    ctx.output(output, || {
        println!(
            "bind {} → kaggle:{}",
            spec.address(use_tls),
            spec.remote_port
        )
    });
    tokio::select! {
        result = serve(listener, upstream, tls) => result,
        result = tokio::signal::ctrl_c() => Ok(result?),
    }
}

async fn bind(spec: &Spec) -> Result<TcpListener> {
    TcpListener::bind((spec.local_host.as_str(), spec.local_port))
        .await
        .with_context(|| format!("Could not bind {}", spec.address(false)))
}

#[derive(Clone)]
struct Upstream {
    base: Url,
    token: Option<String>,
    http: Client,
}

impl Upstream {
    fn new(base: &str, token: Option<String>) -> Result<Self> {
        let base = Url::parse(base)?;
        ensure!(
            matches!(base.scheme(), "https" | "http") && base.host().is_some(),
            "Invalid upstream proxy"
        );
        Ok(Self {
            base,
            token,
            http: auth::http()?,
        })
    }

    fn target(&self, uri: &hyper::Uri) -> Url {
        let mut base = self.base.clone();
        let path = format!("{}{}", base.path().trim_end_matches('/'), uri.path());
        base.set_path(&path);
        base.set_query(uri.query());
        base
    }
}

type ProxyBox = UnsyncBoxBody<Bytes, reqwest::Error>;

async fn serve(
    listener: TcpListener,
    upstream: Arc<RwLock<Upstream>>,
    tls: Option<TlsAcceptor>,
) -> Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let upstream = upstream.clone();
        let tls = tls.clone();
        tokio::spawn(async move {
            if let Some(tls) = tls {
                if let Ok(Ok(stream)) = timeout(Duration::from_secs(8), tls.accept(stream)).await {
                    serve_connection(stream, upstream, "https").await;
                }
            } else {
                serve_connection(stream, upstream, "http").await;
            }
        });
    }
}

async fn serve_connection(
    stream: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    upstream: Arc<RwLock<Upstream>>,
    scheme: &'static str,
) {
    let handler = service_fn(move |request| {
        let upstream = upstream.clone();
        async move {
            let upstream = upstream.read().await.clone();
            let response = relay(request, &upstream, scheme)
                .await
                .unwrap_or_else(|_| full(StatusCode::BAD_GATEWAY, "Bad Gateway"));
            Ok::<_, Infallible>(response)
        }
    });
    let _ = http1::Builder::new()
        .serve_connection(TokioIo::new(stream), handler)
        .with_upgrades()
        .await;
}

fn full(status: StatusCode, text: &'static str) -> Response<ProxyBox> {
    let body = Full::new(Bytes::from_static(text.as_bytes()))
        .map_err(|never| match never {})
        .boxed_unsync();
    Response::builder().status(status).body(body).unwrap()
}

fn strip_hop(headers: &mut HeaderMap) {
    let extra: Vec<_> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|item| item.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|value| value.trim().parse::<header::HeaderName>().ok())
        .collect();
    for name in extra {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

fn replace_origin(headers: &mut HeaderMap, base: &Url) {
    if headers.contains_key(header::ORIGIN) {
        if let Ok(origin) = base.origin().ascii_serialization().parse() {
            headers.insert(header::ORIGIN, origin);
        }
    }
    let referer = headers
        .get(header::REFERER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Url::parse(value).ok())
        .and_then(|referer| {
            let mut rewritten = base.clone();
            rewritten.set_path(referer.path());
            rewritten.set_query(referer.query());
            rewritten.as_str().parse().ok()
        });
    if let Some(referer) = referer {
        headers.insert(header::REFERER, referer);
    }
}

async fn relay(
    mut request: Request<Incoming>,
    upstream: &Upstream,
    scheme: &str,
) -> Result<Response<ProxyBox>> {
    let dest = upstream.target(request.uri());
    let mut headers = request.headers().clone();
    let host = request
        .headers()
        .get(header::HOST)
        .and_then(|host| host.to_str().ok())
        .unwrap_or("localhost")
        .to_owned();
    let websocket = request
        .headers()
        .get(header::UPGRADE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("websocket"));
    let key = request.headers().get(header::SEC_WEBSOCKET_KEY).cloned();
    strip_hop(&mut headers);
    headers.remove(header::HOST);
    headers.remove(runtime::PROXY_HEADER);
    replace_origin(&mut headers, &upstream.base);
    if let Some(token) = &upstream.token {
        headers.insert(
            header::HeaderName::from_static("x-colab-runtime-proxy-token"),
            token.parse()?,
        );
        headers.insert(
            "x-colab-client-agent",
            header::HeaderValue::from_static("vscode"),
        );
    }
    let method = request.method().clone();
    if websocket {
        let key = key.context("Missing WebSocket key")?;
        headers.insert(header::SEC_WEBSOCKET_KEY, key.clone());
        headers.insert(
            header::UPGRADE,
            header::HeaderValue::from_static("websocket"),
        );
        headers.insert(
            header::CONNECTION,
            header::HeaderValue::from_static("Upgrade"),
        );
        let remote = upstream
            .http
            .request(method, dest)
            .version(Version::HTTP_11)
            .headers(headers)
            .send()
            .await?;
        if remote.status() != StatusCode::SWITCHING_PROTOCOLS {
            return forward_response(remote, upstream, scheme, &host);
        }
        let expected = derive_accept_key(key.as_bytes());
        ensure!(
            remote
                .headers()
                .get(header::SEC_WEBSOCKET_ACCEPT)
                .is_some_and(|value| value.as_bytes() == expected.as_bytes()),
            "Invalid upstream WebSocket handshake"
        );
        let downstream = hyper::upgrade::on(&mut request);
        let mut response = full(StatusCode::SWITCHING_PROTOCOLS, "");
        *response.headers_mut() = remote.headers().clone();
        let mut remote = remote.upgrade().await?;
        tokio::spawn(async move {
            if let Ok(local) = downstream.await {
                let mut local = TokioIo::new(local);
                let _ = tokio::io::copy_bidirectional(&mut local, &mut remote).await;
            }
        });
        return Ok(response);
    }
    let body = reqwest::Body::wrap_stream(request.into_body().into_data_stream());
    let request = upstream
        .http
        .request(method, dest)
        .headers(headers)
        .body(body)
        .timeout(Duration::from_secs(86_400));
    forward_response(request.send().await?, upstream, scheme, &host)
}

fn forward_response(
    response: reqwest::Response,
    upstream: &Upstream,
    scheme: &str,
    host: &str,
) -> Result<Response<ProxyBox>> {
    let status = response.status();
    let mut headers = response.headers().clone();
    strip_hop(&mut headers);
    if headers
        .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        .and_then(|value| value.to_str().ok())
        == Some(upstream.base.origin().ascii_serialization().as_str())
    {
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            format!("{scheme}://{host}").parse()?,
        );
    }
    let data = response.bytes_stream().map_ok(Frame::data);
    let mut response = Response::new(StreamBody::new(data).boxed_unsync());
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    Ok(response)
}

#[derive(Serialize, Deserialize)]
struct Identity {
    certificate: String,
    key: String,
}

fn tls(ctx: &Context) -> Result<TlsAcceptor> {
    fs::create_dir_all(&ctx.root)?;
    let file = ctx.root.join("rust-forward-tls.json");
    let guard = lock_file(&file.with_extension("lock"))?;
    guard.lock()?;
    let identity = match read_json::<Identity>(&file) {
        Some(identity) => identity,
        None => {
            let rcgen::CertifiedKey { cert, signing_key } =
                rcgen::generate_simple_self_signed(vec![
                    "localhost".into(),
                    "127.0.0.1".into(),
                    "::1".into(),
                ])?;
            let identity = Identity {
                certificate: STANDARD.encode(cert.der()),
                key: STANDARD.encode(signing_key.serialize_der()),
            };
            write_json(&file, &identity)?;
            fs::write(ctx.root.join("rust-forward-tls.crt"), cert.pem())?;
            identity
        }
    };
    let cert = CertificateDer::from(STANDARD.decode(identity.certificate)?);
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(STANDARD.decode(identity.key)?));
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()?
    .with_no_client_auth()
    .with_single_cert(vec![cert], key)?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parses_forward_syntax() {
        assert_eq!(
            Spec::parse("8000").unwrap(),
            Spec {
                local_host: "127.0.0.1".into(),
                local_port: 8000,
                remote_port: 8000
            }
        );
        assert_eq!(Spec::parse("[::1]:18000:8000").unwrap().local_port, 18000);
        for value in ["0", "65536", "1.5", ":80:80", "host:80:90:100"] {
            assert!(Spec::parse(value).is_err());
        }
    }

    #[tokio::test]
    async fn forwards_http_paths_body_and_origin() {
        let target = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = target.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = target.accept().await.unwrap();
            let handler = service_fn(move |request: Request<Incoming>| async move {
                assert_eq!(request.uri().to_string(), "/prefix/a%20b?p=x");
                assert_eq!(
                    request.headers()["x-colab-runtime-proxy-token"],
                    "proxy-test"
                );
                assert_eq!(
                    request.headers()["origin"],
                    format!("http://{address}").as_str()
                );
                let body = request.into_body().collect().await.unwrap().to_bytes();
                let output = Response::builder()
                    .header("Access-Control-Allow-Origin", format!("http://{address}"))
                    .body(Full::new(body))
                    .unwrap();
                Ok::<_, Infallible>(output)
            });
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), handler)
                .await;
        });
        let forward = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let bind = forward.local_addr().unwrap();
        let upstream = Upstream::new(
            &format!("http://{address}/prefix"),
            Some("proxy-test".into()),
        )
        .unwrap();
        let worker = tokio::spawn(serve(forward, Arc::new(RwLock::new(upstream)), None));
        let output = auth::http()
            .unwrap()
            .post(format!("http://{bind}/a%20b?p=x"))
            .header("Origin", format!("http://{bind}"))
            .body("hello")
            .send()
            .await
            .unwrap();
        assert_eq!(
            output.headers()["access-control-allow-origin"],
            format!("http://{bind}").as_str()
        );
        assert_eq!(output.text().await.unwrap(), "hello");
        worker.abort();
        server.abort();
    }

    #[tokio::test]
    async fn relays_websocket_frames_and_closes() {
        use futures::{SinkExt, StreamExt};
        use tokio_tungstenite::{accept_async, connect_async, tungstenite::Message};

        let target = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = target.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = target.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let frame = ws.next().await.unwrap().unwrap();
            ws.send(frame).await.unwrap();
            ws.close(None).await.unwrap();
        });
        let local = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let bind = local.local_addr().unwrap();
        let upstream = Upstream::new(&format!("http://{address}/prefix"), None).unwrap();
        let worker = tokio::spawn(serve(local, Arc::new(RwLock::new(upstream)), None));
        timeout(Duration::from_secs(5), async {
            let (mut socket, _) = connect_async(format!("ws://{bind}/socket")).await.unwrap();
            let frame = Message::Text("round trip".into());
            socket.send(frame.clone()).await.unwrap();
            assert_eq!(socket.next().await.unwrap().unwrap(), frame);
            assert!(socket.next().await.unwrap().unwrap().is_close());
        })
        .await
        .unwrap();
        server.await.unwrap();
        worker.abort();
    }

    #[tokio::test]
    async fn reuses_a_trusted_local_tls_certificate() {
        let root = std::env::temp_dir().join(format!("colab-forward-{}", Uuid::new_v4()));
        let ctx = Context {
            root: root.clone(),
            profile: None,
            json: false,
            verbose: false,
        };
        let _first = tls(&ctx).unwrap();
        let pem = fs::read(root.join("rust-forward-tls.crt")).unwrap();
        let second = tls(&ctx).unwrap();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let bind = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let stream = second.accept(stream).await.unwrap();
            let handler = service_fn(|_: Request<Incoming>| async {
                Ok::<_, Infallible>(Response::new(Full::new(Bytes::from_static(b"TLS"))))
            });
            http1::Builder::new()
                .serve_connection(TokioIo::new(stream), handler)
                .await
                .unwrap();
        });
        let client = Client::builder()
            .no_proxy()
            .add_root_certificate(reqwest::Certificate::from_pem(&pem).unwrap())
            .build()
            .unwrap();
        let output = client
            .get(format!("https://{bind}/"))
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .unwrap();
        assert_eq!(output.text().await.unwrap(), "TLS");
        server.abort();
        fs::remove_dir_all(root).unwrap();
    }
}
