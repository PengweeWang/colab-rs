use bytes::Bytes;
use futures::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper::{
    Request, Response, StatusCode, body::Incoming, header, server::conn::http1, service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    fs,
    path::PathBuf,
    process::Output,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    process::Command,
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Message, handshake::derive_accept_key, protocol::Role},
};
use url::Url;
use uuid::Uuid;

struct Fixture {
    root: PathBuf,
    address: String,
    task: JoinHandle<()>,
    service: Arc<Service>,
}

struct Service {
    address: String,
    assigned: AtomicBool,
    keep_alives: AtomicUsize,
    connections: AtomicUsize,
    submissions: AtomicUsize,
    journal: Mutex<Vec<Value>>,
    session: Mutex<Option<String>>,
    content: Mutex<Option<String>>,
}

impl Fixture {
    async fn new() -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let service = Arc::new(Service {
            address: address.clone(),
            assigned: AtomicBool::new(false),
            keep_alives: AtomicUsize::new(0),
            connections: AtomicUsize::new(0),
            submissions: AtomicUsize::new(0),
            journal: Mutex::new(Vec::new()),
            session: Mutex::new(None),
            content: Mutex::new(None),
        });
        let running = service.clone();
        let task = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                let state = running.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request| route(state.clone(), request));
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(socket), service)
                        .with_upgrades()
                        .await;
                });
            }
        });
        let root = std::env::temp_dir().join(format!("colab-cli-it-{}", Uuid::new_v4()));
        fs::create_dir_all(&root).unwrap();
        Self {
            root,
            address,
            task,
            service,
        }
    }

    async fn run(&self, args: &[&str]) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_colab-rs"));
        command
            .args(args)
            .env("COLAB_CONFIG_DIR", &self.root)
            .env("COLAB_CLIENT_ID", "mock-client")
            .env("COLAB_CLIENT_SECRET", "mock-secret")
            .env("COLAB_DRIVE_CLIENT_ID", "mock-client")
            .env("COLAB_DRIVE_CLIENT_SECRET", "mock-secret")
            .env("COLAB_DRIVE_API_DOMAIN", &self.address)
            .env("COLAB_OAUTH_TOKEN_URL", format!("{}/token", self.address))
            .env(
                "COLAB_OAUTH_USERINFO_URL",
                format!("{}/userinfo", self.address),
            )
            .env("COLAB_API_DOMAIN", &self.address)
            .env("COLAB_GAPI_DOMAIN", &self.address)
            .env("COLAB_AUTH_TIMEOUT_SECONDS", "8")
            .env_remove("COLAB_PROFILE")
            .env_remove("COLAB_KAGGLE_URL")
            .env("NO_PROXY", "127.0.0.1,localhost")
            .kill_on_drop(true);
        timeout(Duration::from_secs(18), command.output())
            .await
            .unwrap_or_else(|_| panic!("CLI timed out for {args:?}"))
            .unwrap()
    }

    fn store_auth(&self) {
        fs::write(self.root.join("auth.json"), json!({
            "id":"legacy", "refreshToken":"mock-refresh", "account":{"id":"test@example.com","label":"Tester"}, "scopes":[]
        }).to_string()).unwrap();
    }

    fn store_runtime(&self) {
        fs::write(self.root.join("servers.json"), json!([{
            "id": "12345678-1234-4234-8234-123456789012", "endpoint": "mock-runtime",
            "label": "Colab CPU", "variant":"DEFAULT", "proxyUrl":self.address, "token":"proxy-token",
            "tokenExpiry":"2099-01-01T00:00:00.000Z", "dateAssigned":"2026-01-01T00:00:00.000Z"
        }]).to_string()).unwrap();
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn success(output: Output) -> String {
    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn output_json(output: Output) -> Value {
    serde_json::from_str(&success(output)).unwrap()
}

async fn route(
    state: Arc<Service>,
    mut request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let path = request.uri().path().to_owned();
    let method = request.method().as_str().to_owned();
    let value = match (method.as_str(), path.as_str()) {
        ("POST", "/token") => {
            let body = request.into_body().collect().await.unwrap().to_bytes();
            let form: std::collections::HashMap<_, _> =
                url::form_urlencoded::parse(&body).into_owned().collect();
            assert_eq!(form["client_id"], "mock-client");
            match form["grant_type"].as_str() {
                "authorization_code" => {
                    assert_eq!(form["code"], "test-code");
                    assert!(form["code_verifier"].len() >= 43);
                }
                "refresh_token" => assert_eq!(form["refresh_token"], "mock-refresh"),
                kind => panic!("unexpected grant {kind}"),
            }
            json!({"access_token":"mock-access", "refresh_token":"mock-refresh", "expires_in":3600, "scope":"profile email"})
        }
        ("GET", "/userinfo") => {
            assert_eq!(request.headers()["authorization"], "Bearer mock-access");
            json!({"email":"test@example.com", "name":"Tester"})
        }
        ("GET", "/tun/m/assign") => {
            assert!(request.uri().query().unwrap().contains("authuser=0"));
            assert_eq!(request.headers()["authorization"], "Bearer mock-access");
            json!({"token":"xsrf", "p":false})
        }
        ("POST", "/tun/m/assign") => {
            assert_eq!(request.headers()["x-goog-colab-token"], "xsrf");
            assert!(request.uri().query().unwrap().contains("accelerator=T4"));
            state.assigned.store(true, Ordering::SeqCst);
            let reply = json!({"variant":1,"accelerator":"T4","endpoint":"mock-runtime","outcome":4,
                "runtimeProxyInfo":{"url":state.address,"token":"proxy-token","tokenExpiresInSeconds":3600}});
            return Ok(Response::new(Full::new(Bytes::from(format!(
                ")]}}'\n{reply}"
            )))));
        }
        ("GET", "/tun/m/mock-runtime/keep-alive/") => {
            assert_eq!(request.headers()["x-colab-tunnel"], "Google");
            state.keep_alives.fetch_add(1, Ordering::SeqCst);
            json!({})
        }
        ("GET", "/v1/assignments") => {
            if state.assigned.load(Ordering::SeqCst) {
                json!({"assignments":[{"endpoint":"mock-runtime","machineShape":"SHAPE_DEFAULT","variant":"VARIANT_GPU",
                    "accelerator":"t4","runtimeProxyInfo":{"url":state.address,"token":"proxy-token","tokenTtl":"3600s"}}]})
            } else {
                json!({})
            }
        }
        ("GET", "/v1/runtime-proxy-token") => {
            assert!(
                request
                    .uri()
                    .query()
                    .unwrap()
                    .contains("endpoint=mock-runtime")
            );
            json!({"url":state.address,"token":"proxy-token","tokenTtl":"3600s"})
        }
        ("GET", "/forward-test") => {
            assert_eq!(
                request.headers()["x-colab-runtime-proxy-token"],
                "proxy-token"
            );
            return Ok(body(StatusCode::OK, "forwarded"));
        }
        ("GET", "/api/status") => {
            assert_eq!(
                request.headers()["x-colab-runtime-proxy-token"],
                "proxy-token"
            );
            json!({"started":"2026-01-02T00:00:00Z"})
        }
        ("PUT", "/api/contents/content/data.txt") => {
            let body = request.into_body().collect().await.unwrap().to_bytes();
            let model: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(model["format"], "base64");
            *state.content.lock().unwrap() = Some(model["content"].as_str().unwrap().to_owned());
            json!({"type":"file"})
        }
        ("GET", "/api/contents/content/data.txt") => {
            let content = state.content.lock().unwrap().clone().unwrap();
            if request.uri().query() == Some("content=0") {
                json!({"type":"file","size":5})
            } else {
                json!({"type":"file","format":"base64","content":content})
            }
        }
        ("GET", "/drive/v3/files/mock-file") => {
            if request.uri().query().unwrap().contains("alt=media") {
                assert_eq!(request.headers()[header::RANGE], "bytes=2-");
                return Ok(Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(header::CONTENT_RANGE, "bytes 2-4/5")
                    .body(Full::new(Bytes::from_static(b"llo")))
                    .unwrap());
            }
            json!({"id":"mock-file","name":"test.txt","mimeType":"text/plain","size":"5",
                "md5Checksum":"5d41402abc4b2a76b9719d911017c592","modifiedTime":"2026-01-01T00:00:00Z"})
        }
        ("GET", "/tun/m/unassign/mock-runtime") => json!({"token":"remove"}),
        ("POST", "/tun/m/unassign/mock-runtime") => {
            assert_eq!(request.headers()["x-goog-colab-token"], "remove");
            state.assigned.store(false, Ordering::SeqCst);
            return Ok(body(StatusCode::NO_CONTENT, ""));
        }
        ("GET", "/api/sessions") => json!([]),
        ("POST", "/api/sessions") => json!({"kernel":{"id":"mock-kernel"}}),
        ("POST", "/api/kernels/mock-kernel/restart") => json!({"id":"mock-kernel"}),
        ("GET", "/colab/tty") => {
            assert_eq!(
                request.headers()["x-colab-runtime-proxy-token"],
                "proxy-token"
            );
            let (response, upgrade) = websocket(&mut request);
            tokio::spawn(async move {
                let raw = TokioIo::new(upgrade.await.unwrap());
                let mut socket = WebSocketStream::from_raw_socket(raw, Role::Server, None).await;
                let bootstrap = ws_recv(&mut socket).await;
                assert!(
                    bootstrap["data"]
                        .as_str()
                        .unwrap()
                        .contains("tmux switch-client")
                );
                assert!(ws_recv(&mut socket).await["cols"].is_u64());
                let value = ws_recv(&mut socket).await;
                assert_eq!(value["data"], "show\n");
                ws_send(&mut socket, json!({"data":"mock terminal\r\n"})).await;
                let _ = socket.next().await;
            });
            return Ok(response);
        }
        ("GET", "/api/kernels/mock-kernel/channels") => {
            assert_eq!(
                request.headers()["x-colab-runtime-proxy-token"],
                "proxy-token"
            );
            let session = request
                .uri()
                .query()
                .unwrap()
                .strip_prefix("session_id=")
                .unwrap()
                .to_owned();
            let (response, upgrade) = websocket(&mut request);
            tokio::spawn(async move {
                let raw = TokioIo::new(upgrade.await.unwrap());
                let mut socket = WebSocketStream::from_raw_socket(raw, Role::Server, None).await;
                let connection = state.connections.fetch_add(1, Ordering::SeqCst);
                if connection == 0 {
                    *state.session.lock().unwrap() = Some(session.clone());
                    let probe = ws_recv(&mut socket).await;
                    assert_eq!(probe["header"]["msg_type"], "kernel_info_request");
                    ws_send(
                        &mut socket,
                        event(&probe, "shell", "kernel_info_reply", json!({})),
                    )
                    .await;
                    let boot = ws_recv(&mut socket).await;
                    assert!(
                        boot["content"]["code"]
                            .as_str()
                            .unwrap()
                            .contains("_colab_cli_install_journal")
                    );
                    assert_eq!(boot["content"]["silent"], true);
                    ws_send(
                        &mut socket,
                        event(&boot, "shell", "execute_reply", json!({"status":"ok"})),
                    )
                    .await;
                    ws_send(
                        &mut socket,
                        event(&boot, "iopub", "status", json!({"execution_state":"idle"})),
                    )
                    .await;
                    let run = ws_recv(&mut socket).await;
                    state.submissions.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(run["content"]["code"], "print('example')");
                    let mut rows = vec![
                        event(
                            &run,
                            "iopub",
                            "stream",
                            json!({"name":"stdout","text":"first\n"}),
                        ),
                        event(
                            &run,
                            "iopub",
                            "stream",
                            json!({"name":"stdout","text":"second\n"}),
                        ),
                        event(&run, "shell", "execute_reply", json!({"status":"ok"})),
                        event(&run, "iopub", "status", json!({"execution_state":"idle"})),
                    ];
                    for (index, row) in rows.iter_mut().enumerate() {
                        let seq = index + 1;
                        row["seq"] = json!(seq);
                        row["metadata"] = json!({"colab_cli_journal":{"exec":run["header"]["msg_id"],"seq":seq,"ok":true}});
                    }
                    *state.journal.lock().unwrap() = rows.clone();
                    ws_send(&mut socket, rows[0].clone()).await;
                    socket.close(None).await.unwrap();
                } else {
                    assert_eq!(
                        state.session.lock().unwrap().as_deref(),
                        Some(session.as_str())
                    );
                    if let Ok(Some(Ok(message))) =
                        timeout(Duration::from_secs(3), socket.next()).await
                        && message.is_text()
                    {
                        state.submissions.fetch_add(1, Ordering::SeqCst);
                        panic!("execution was resubmitted during recovery");
                    }
                }
            });
            return Ok(response);
        }
        ("GET", path) if path.starts_with("/api/contents/tmp/colab-cli-journal-v1/") => {
            if path.ends_with(".jsonl") {
                let text: String = state
                    .journal
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|row| format!("{row}\n"))
                    .collect();
                json!({"content":text})
            } else {
                json!({"content":[{"name":"000000000001.jsonl"}]})
            }
        }
        ("DELETE", path) if path.starts_with("/api/contents/tmp/colab-cli-journal-v1/") => {
            return Ok(body(StatusCode::NO_CONTENT, ""));
        }
        _ => return Ok(body(StatusCode::NOT_FOUND, "no fixture route")),
    };
    Ok(body(StatusCode::OK, value.to_string()))
}

fn websocket(
    request: &mut Request<Incoming>,
) -> (Response<Full<Bytes>>, hyper::upgrade::OnUpgrade) {
    let key = derive_accept_key(request.headers()[header::SEC_WEBSOCKET_KEY].as_bytes());
    let upgrade = hyper::upgrade::on(request);
    let response = Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header(header::CONNECTION, "Upgrade")
        .header(header::UPGRADE, "websocket")
        .header(header::SEC_WEBSOCKET_ACCEPT, key)
        .body(Full::default())
        .unwrap();
    (response, upgrade)
}

fn body(status: StatusCode, content: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(content.into()))
        .unwrap()
}

type ServerSocket = WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>;

async fn ws_recv(socket: &mut ServerSocket) -> Value {
    let text = socket.next().await.unwrap().unwrap().into_text().unwrap();
    serde_json::from_str(text.as_str()).unwrap()
}

async fn ws_send(socket: &mut ServerSocket, value: Value) {
    socket
        .send(Message::Text(value.to_string().into()))
        .await
        .unwrap();
}

fn event(request: &Value, channel: &str, kind: &str, content: Value) -> Value {
    json!({"header":{"msg_type":kind},"parent_header":{"msg_id":request["header"]["msg_id"]},"metadata":{},"channel":channel,"content":content})
}

#[tokio::test]
async fn background_oauth_accepts_callback_and_persists_session() {
    let fixture = Fixture::new().await;
    assert_eq!(
        output_json(fixture.run(&["auth", "status", "--json"]).await)["loggedIn"],
        false
    );
    let login = output_json(fixture.run(&["--json", "auth", "login"]).await);
    assert_eq!(login["event"], "auth_required");
    let url = Url::parse(login["url"].as_str().unwrap()).unwrap();
    let state = url.query_pairs().find(|(key, _)| key == "state").unwrap().1;
    let redirect = url
        .query_pairs()
        .find(|(key, _)| key == "redirect_uri")
        .unwrap()
        .1;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let wrong = client
        .get(redirect.as_ref())
        .query(&[("state", "wrong"), ("code", "test-code")])
        .send()
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::BAD_REQUEST);
    client
        .get(redirect.as_ref())
        .query(&[("state", state.as_ref()), ("code", "test-code")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let session = timeout(Duration::from_secs(5), async {
        loop {
            let result = output_json(fixture.run(&["auth", "status", "--json"]).await);
            if result["loggedIn"] == true {
                break result;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(session["email"], "test@example.com");
    assert_eq!(session["profile"], "default");
}

#[tokio::test]
async fn runtime_create_list_note_and_destroy_over_http() {
    let fixture = Fixture::new().await;
    fixture.store_auth();
    let created = output_json(
        fixture
            .run(&[
                "runtime",
                "create",
                "-a",
                "t4",
                "--note",
                "batch\n model",
                "--json",
            ])
            .await,
    );
    assert_eq!(created["endpoint"], "mock-runtime");
    assert_eq!(created["kernelName"], "python3");
    assert_eq!(created["note"], "batch model");
    let noted = output_json(
        fixture
            .run(&["runtime", "note", "-e", "mock-runtime", "next", "--json"])
            .await,
    );
    assert_eq!(noted["note"], "next");
    let list = output_json(fixture.run(&["runtime", "list", "--json"]).await);
    assert_eq!(list["runtimes"][0]["note"], "next");
    assert_eq!(list["runtimes"][0]["createdAt"], "2026-01-02T00:00:00.000Z");
    let restarted = output_json(
        fixture
            .run(&["runtime", "restart", "-e", "mock-runtime", "--json"])
            .await,
    );
    assert_eq!(restarted["endpoint"], "mock-runtime");
    timeout(Duration::from_secs(5), async {
        while fixture.service.keep_alives.load(Ordering::SeqCst) == 0 {
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    let destroyed = output_json(
        fixture
            .run(&["runtime", "destroy", "-e", "mock-runtime", "--json"])
            .await,
    );
    assert_eq!(destroyed["endpoint"], "mock-runtime");
    assert!(!fixture.service.assigned.load(Ordering::SeqCst));
    assert_eq!(
        output_json(fixture.run(&["runtime", "list", "--json"]).await)["runtimes"],
        json!([])
    );
}

#[tokio::test]
async fn background_exec_recovers_journal_without_resubmitting() {
    let fixture = Fixture::new().await;
    fixture.store_auth();
    fixture.store_runtime();
    let output = success(
        fixture
            .run(&["exec", "-e", "mock-runtime", "-b", "print('example')"])
            .await,
    );
    let id = output.trim();
    assert_eq!(id, "1");
    let followed = success(
        fixture
            .run(&["exec", "-e", "mock-runtime", "attach", id])
            .await,
    );
    assert_eq!(followed.lines().collect::<Vec<_>>(), ["first", "second"]);
    assert!(fixture.service.connections.load(Ordering::SeqCst) >= 2);
    assert_eq!(fixture.service.submissions.load(Ordering::SeqCst), 1);
    let list = success(fixture.run(&["exec", "list", "-e", "mock-runtime"]).await);
    assert!(list.contains("1\tdone"));
    let cleared = success(
        fixture
            .run(&["exec", "clear", "-e", "mock-runtime", id])
            .await,
    );
    assert!(cleared.contains("Cleared execution 1."));
}

#[tokio::test]
async fn transfers_runtime_contents_and_verifies_download() {
    let fixture = Fixture::new().await;
    fixture.store_auth();
    fixture.store_runtime();
    let input = fixture.root.join("data.txt");
    fs::write(&input, b"hello").unwrap();
    let upload = output_json(
        fixture
            .run(&[
                "fs",
                "upload",
                input.to_str().unwrap(),
                "-e",
                "mock-runtime",
                "--json",
            ])
            .await,
    );
    assert_eq!(upload["remotePath"], "content/data.txt");
    assert_eq!(upload["sizeBytes"], 5);
    let output = fixture.root.join("copy.txt");
    let download = output_json(
        fixture
            .run(&[
                "fs",
                "download",
                "data.txt",
                "-o",
                output.to_str().unwrap(),
                "-e",
                "mock-runtime",
                "--json",
            ])
            .await,
    );
    assert_eq!(download["sizeBytes"], 5);
    assert_eq!(fs::read(output).unwrap(), b"hello");
}

#[tokio::test]
async fn resumes_a_drive_download_and_checks_its_md5() {
    use sha2::{Digest, Sha256};

    let fixture = Fixture::new().await;
    fs::write(
        fixture.root.join("drive-auth.json"),
        json!({
            "clientId":"mock-client","refreshToken":"mock-refresh","email":"test@example.com"
        })
        .to_string(),
    )
    .unwrap();
    let fingerprint = format!(
        "{:x}",
        Sha256::digest(
            json!([
                "mock-file",
                5,
                "5d41402abc4b2a76b9719d911017c592",
                "2026-01-01T00:00:00Z"
            ])
            .to_string()
        )
    );
    let output = fixture.root.join("test.txt");
    let part = fixture
        .root
        .join(format!("test.txt.{}.part", &fingerprint[..16]));
    fs::write(&part, b"he").unwrap();
    let result = output_json(
        fixture
            .run(&[
                "drive",
                "download",
                "mock-file",
                "-o",
                output.to_str().unwrap(),
                "--json",
            ])
            .await,
    );
    assert_eq!(result["resumedFrom"], 2);
    assert_eq!(result["md5Verified"], true);
    assert_eq!(fs::read(&output).unwrap(), b"hello");
    assert!(!part.exists());
}

#[tokio::test]
async fn detaches_a_shell_and_replays_its_output() {
    let fixture = Fixture::new().await;
    fixture.store_auth();
    fixture.store_runtime();
    let output = success(fixture.run(&["shell", "-e", "mock-runtime", "-b"]).await);
    let id = output.trim();
    assert_eq!(id, "1");
    assert!(success(fixture.run(&["shell", "list"]).await).contains("1\tmock-runtime\trunning"));
    success(
        fixture
            .run(&["shell", "send", id, "--data", r"show\n"])
            .await,
    );
    timeout(Duration::from_secs(5), async {
        loop {
            let result = success(fixture.run(&["shell", "attach", id, "--tail", "1"]).await);
            if result == "mock terminal\n" {
                break;
            }
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    success(
        fixture
            .run(&["runtime", "destroy", "-e", "mock-runtime"])
            .await,
    );
}

#[tokio::test]
async fn starts_lists_and_closes_a_detached_forward() {
    let fixture = Fixture::new().await;
    fixture.store_auth();
    fixture.store_runtime();
    let available = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = available.local_addr().unwrap();
    drop(available);
    let spec = format!("{}:8080", address.port());
    let data = output_json(
        fixture
            .run(&["pf", "create", &spec, "-e", "mock-runtime", "--json"])
            .await,
    );
    assert_eq!(data["remotePort"], 8080);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let output = client
        .get(format!("http://{address}/forward-test"))
        .send()
        .await
        .unwrap();
    assert_eq!(output.text().await.unwrap(), "forwarded");
    let list = output_json(
        fixture
            .run(&["pf", "list", "-e", "mock-runtime", "--json"])
            .await,
    );
    assert_eq!(list["sessions"][0]["id"], data["id"]);
    let result = output_json(
        fixture
            .run(&["pf", "close", "--all", "-e", "mock-runtime", "--json"])
            .await,
    );
    assert_eq!(result["closed"], json!([data["id"]]));
    assert!(
        client
            .get(format!("http://{address}/forward-test"))
            .send()
            .await
            .is_err()
    );
}
