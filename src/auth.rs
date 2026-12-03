use crate::config::{
    Context, auth_timeout, detach, read_json, valid_name, write_atomic, write_json,
};
use anyhow::{Context as _, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use clap::{Subcommand, ValueEnum};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    env, fs, io,
    path::{Path, PathBuf},
    process::Command as Process,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::{Instant, sleep, timeout},
};
use url::Url;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum Kind {
    Colab,
    Drive,
    #[value(name = "drive-mount")]
    Mount,
}

#[derive(Subcommand)]
pub enum Command {
    /// Sign in with Google OAuth
    Login,
    /// Show authentication status
    Status,
    /// Sign out and revoke tokens
    Logout,
    /// List account profiles selectable with COLAB_PROFILE
    List,
}

#[derive(Serialize, Deserialize)]
struct Account {
    id: String,
    label: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ColabSession {
    id: String,
    refresh_token: String,
    account: Account,
    scopes: Vec<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DriveSession {
    refresh_token: String,
    #[serde(default)]
    client_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    email: Option<String>,
}

pub struct Credentials {
    pub id: String,
    pub secret: String,
    pub scopes: &'static [&'static str],
}

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Colab => "colab",
            Self::Drive => "drive",
            Self::Mount => "drive-mount",
        }
    }

    fn namespace(self) -> &'static str {
        match self {
            Self::Colab => "auth",
            _ => self.name(),
        }
    }

    fn path(self, ctx: &Context) -> PathBuf {
        match self {
            Self::Colab => ctx.profile_dir().join("auth.json"),
            Self::Drive => ctx.root.join("drive-auth.json"),
            Self::Mount => ctx.root.join("drive-mount-auth.json"),
        }
    }

    pub fn credentials(self) -> Result<Credentials> {
        let (prefix, scopes): (_, &[_]) = match self {
            Self::Colab => (
                "COLAB",
                &[
                    "profile",
                    "email",
                    "https://www.googleapis.com/auth/colaboratory",
                ],
            ),
            Self::Drive => (
                "COLAB_DRIVE",
                &["email", "https://www.googleapis.com/auth/drive"],
            ),
            Self::Mount => (
                "COLAB_DRIVEFS",
                &[
                    "email",
                    "https://www.googleapis.com/auth/drive",
                    "https://www.googleapis.com/auth/client_channel",
                ],
            ),
        };
        let id_key = format!("{prefix}_CLIENT_ID");
        let secret_key = format!("{prefix}_CLIENT_SECRET");
        let id = env::var(&id_key).ok().filter(|s| !s.is_empty());
        let secret = env::var(&secret_key).ok().filter(|s| !s.is_empty());
        let (Some(id), Some(secret)) = (id, secret) else {
            bail!("OAuth credentials are required. Set {id_key} and {secret_key}.");
        };
        Ok(Credentials { id, secret, scopes })
    }

    fn saved(self, ctx: &Context) -> Option<(String, Option<String>, Option<String>)> {
        let path = self.path(ctx);
        if matches!(self, Self::Colab) {
            let session: ColabSession = read_json(&path)?;
            Some((
                session.refresh_token,
                Some(session.account.id),
                Some(session.account.label),
            ))
        } else {
            let session: DriveSession = read_json(&path)?;
            Some((session.refresh_token, session.email, None))
        }
    }

    async fn exchange(
        self,
        ctx: &Context,
        client: &Client,
        fields: &[(&str, &str)],
    ) -> Result<Value> {
        let credentials = self.credentials()?;
        if !matches!(self, Self::Colab) && fields.iter().any(|(key, _)| *key == "refresh_token") {
            let session: DriveSession =
                read_json(&self.path(ctx)).context("Drive credentials are unavailable")?;
            ensure!(
                session.client_id.is_empty() || session.client_id == credentials.id,
                "OAuth client changed. Run 'colab-rs {} login' again.",
                self.namespace()
            );
        }
        let url = endpoint(
            "COLAB_OAUTH_TOKEN_URL",
            "https://oauth2.googleapis.com/token",
        );
        let mut form = vec![
            ("client_id", credentials.id.as_str()),
            ("client_secret", credentials.secret.as_str()),
        ];
        form.extend_from_slice(fields);
        let response = client
            .post(url)
            .form(&form)
            .send()
            .await?
            .error_for_status()?;
        Ok(response.json().await?)
    }

    pub fn refresh_token(self, ctx: &Context) -> Result<String> {
        self.saved(ctx)
            .map(|saved| saved.0)
            .with_context(|| match self {
                Self::Colab => format!(
                    "Not logged in{}. Run '{}' first.",
                    ctx.label(),
                    ctx.login_command()
                ),
                _ => format!(
                    "Drive not authorized. Run 'colab-rs {} login' first.",
                    self.namespace()
                ),
            })
    }

    pub fn email(self, ctx: &Context) -> Option<String> {
        self.saved(ctx).and_then(|saved| saved.1)
    }

    pub async fn tokens(self, ctx: &Context, client: &Client) -> Result<Value> {
        let refresh = self.refresh_token(ctx)?;
        self.exchange(
            ctx,
            client,
            &[("grant_type", "refresh_token"), ("refresh_token", &refresh)],
        )
        .await
    }

    pub async fn access_token(self, ctx: &Context, client: &Client) -> Result<String> {
        let value = self.tokens(ctx, client).await?;
        Ok(required(&value, "access_token")?.to_owned())
    }
}

pub fn http() -> Result<Client> {
    Ok(Client::builder()
        .connect_timeout(Duration::from_secs(20))
        .timeout(Duration::from_secs(90))
        .redirect(reqwest::redirect::Policy::none())
        .build()?)
}

fn endpoint(name: &str, fallback: &str) -> String {
    env::var(name).unwrap_or_else(|_| fallback.to_owned())
}

fn required<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .filter(|value| !value.is_empty())
        .with_context(|| format!("OAuth response missing {key}"))
}

pub async fn run(ctx: &Context, kind: Kind, command: Command) -> Result<()> {
    if matches!(command, Command::List) {
        ensure!(
            matches!(kind, Kind::Colab),
            "Profiles only apply to Colab authentication"
        );
        return list(ctx);
    }
    let saved = kind.saved(ctx);
    let is_colab = matches!(kind, Kind::Colab);
    let is_mount = matches!(kind, Kind::Mount);
    let configured = !is_mount || kind.credentials().is_ok();
    let namespace = kind.namespace();
    let (action, key) = match command {
        Command::Login if saved.is_none() || !is_colab => {
            if let Some((_, email, _)) = &saved
                && kind.tokens(ctx, &http()?).await.is_ok_and(|tokens| {
                    !is_mount
                        || kind
                            .credentials()
                            .is_ok_and(|creds| missing_scopes(&creds, &tokens).is_empty())
                })
            {
                ctx.output(
                        json!({"command": format!("{namespace}.login"), "alreadyLoggedIn": true, "email": email}),
                        || println!("Google Drive is authorized"),
                    );
                return Ok(());
            }
            if ctx.json {
                return background(ctx, kind).await;
            }
            let email = login(ctx, kind, |url, _| {
                eprintln!("Open this URL to sign in:\n{url}");
                open_browser(url);
                Ok(())
            })
            .await?;
            println!(
                "Signed in as {email}{}",
                if is_colab { ctx.label() } else { String::new() }
            );
            return Ok(());
        }
        Command::Login => ("login", "alreadyLoggedIn"),
        Command::Status => ("status", if is_colab { "loggedIn" } else { "authorized" }),
        Command::Logout => {
            if let Some((refresh, _, _)) = &saved {
                let _ = http()?
                    .post(endpoint(
                        "COLAB_OAUTH_REVOKE_URL",
                        "https://oauth2.googleapis.com/revoke",
                    ))
                    .form(&[("token", refresh)])
                    .timeout(Duration::from_secs(10))
                    .send()
                    .await;
                match fs::remove_file(kind.path(ctx)) {
                    Ok(()) => (),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                    Err(error) => return Err(error.into()),
                }
            }
            ("logout", "wasLoggedIn")
        }
        Command::List => unreachable!(),
    };
    let mut result =
        json!({"command": format!("{namespace}.{action}"), (key): configured && saved.is_some()});
    if is_mount {
        result["configured"] = json!(configured);
    }
    if !is_colab && configured && (action == "status" || saved.is_some()) {
        result["email"] = json!(null);
    }
    if is_colab {
        result["profile"] = json!(ctx.profile_name());
    }
    if configured && let Some((_, email, name)) = &saved {
        if let Some(email) = email {
            result["email"] = json!(email);
        }
        if let Some(name) = name {
            result["name"] = json!(name);
        }
    }
    ctx.output(result, || {
        let label = if is_colab { ctx.label() } else { String::new() };
        match (action, saved, is_colab) {
            ("status", Some((_, Some(email), Some(name))), true) => {
                println!("Logged in as: {name} ({email}){label}")
            }
            ("status", None, true) => println!(
                "Not logged in{label}. Run '{}' to sign in.",
                ctx.login_command()
            ),
            ("status", Some((_, email, _)), false) => println!(
                "Google Drive is authorized{}",
                email.map_or_else(String::new, |email| format!(" ({email})"))
            ),
            ("status", None, false) => println!(
                "Google Drive is not authorized. Run 'colab-rs {namespace} login' to authorize."
            ),
            ("login", Some((_, Some(email), Some(name))), _) => {
                println!("Already logged in as {name} ({email}){label}")
            }
            ("logout", Some((_, email, _)), _) => println!(
                "Signed out{}{label}",
                email.map_or_else(String::new, |email| format!(" from {email}"))
            ),
            _ => println!("Not logged in{label}."),
        }
    });
    Ok(())
}

pub fn missing_scopes(creds: &Credentials, tokens: &Value) -> Vec<&'static str> {
    let Some(scopes) = tokens["scope"].as_str() else {
        return Vec::new();
    };
    creds
        .scopes
        .iter()
        .copied()
        .filter(|scope| {
            !scopes.split_ascii_whitespace().any(|value| {
                value == *scope
                    || (*scope == "email"
                        && value == "https://www.googleapis.com/auth/userinfo.email")
            })
        })
        .collect()
}

fn list(ctx: &Context) -> Result<()> {
    let parent = ctx.root.join("profiles");
    let mut names: Vec<_> = fs::read_dir(&parent)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .filter_map(|entry| entry.file_name().into_string().ok())
        .filter(|name| name != "default" && valid_name(name))
        .collect();
    names.sort();
    names.insert(0, "default".into());
    let profiles: Vec<_> = names
        .iter()
        .map(|name| {
            let path = if name == "default" {
                ctx.root.join("auth.json")
            } else {
                parent.join(name).join("auth.json")
            };
            let email = read_json::<ColabSession>(&path).map(|session| session.account.id);
            json!({"name": name, "email": email, "active": name == ctx.profile_name()})
        })
        .collect();
    ctx.output(
        json!({"command": "auth.list", "profiles": profiles}),
        || {
            let width = names.iter().map(String::len).max().unwrap_or_default();
            for (name, p) in names.iter().zip(&profiles) {
                println!(
                    "{} {name:width$}  {}",
                    if p["active"] == true { "*" } else { " " },
                    p["email"].as_str().unwrap_or("(not logged in)")
                );
            }
        },
    );
    Ok(())
}

async fn background(ctx: &Context, kind: Kind) -> Result<()> {
    let seconds = auth_timeout(env::var("COLAB_AUTH_TIMEOUT_SECONDS").ok().as_deref())?;
    kind.credentials()?;
    let path = ctx.root.join(format!(".oauth-{}.json", Uuid::new_v4()));
    let mut child = detach(&mut Process::new(env::current_exe()?))
        .arg("auth-worker")
        .arg(&path)
        .arg(kind.name())
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(event) = read_json::<Value>(&path) {
            fs::remove_file(&path)?;
            println!("{event}");
            return Ok(());
        }
        if child.try_wait()?.is_some() || Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            let _ = fs::remove_file(&path);
            bail!("Could not start OAuth callback listener (timeout {seconds}s)");
        }
        sleep(Duration::from_millis(35)).await;
    }
}

pub async fn worker(ctx: &Context, kind: Kind, file: &Path) -> Result<()> {
    login(ctx, kind, |url, timeout_seconds| {
        write_atomic(file, serde_json::to_string(&json!({
            "event": "auth_required", "authType": kind.name(), "url": url, "timeoutSeconds": timeout_seconds,
        }))?.as_bytes())
    }).await?;
    Ok(())
}

async fn login(
    ctx: &Context,
    kind: Kind,
    ready: impl FnOnce(&str, u64) -> Result<()>,
) -> Result<String> {
    let seconds = auth_timeout(env::var("COLAB_AUTH_TIMEOUT_SECONDS").ok().as_deref())?;
    let credentials = kind.credentials()?;
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let redirect = format!("http://{}", listener.local_addr()?);
    let verifier = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    let state = format!("nonce={}", Uuid::new_v4());
    let mut url = Url::parse(&endpoint(
        "COLAB_OAUTH_AUTHORIZE_URL",
        "https://accounts.google.com/o/oauth2/v2/auth",
    ))?;
    let email_hint = ctx
        .profile
        .as_deref()
        .filter(|p| p.contains('@'))
        .filter(|_| matches!(kind, Kind::Colab));
    url.query_pairs_mut().extend_pairs([
        ("client_id", credentials.id.as_str()),
        ("redirect_uri", &redirect),
        ("response_type", "code"),
        ("access_type", "offline"),
        ("state", &state),
        ("code_challenge", &challenge),
        ("code_challenge_method", "S256"),
        ("scope", &credentials.scopes.join(" ")),
        (
            "prompt",
            if matches!(kind, Kind::Colab) {
                "select_account consent"
            } else {
                "consent"
            },
        ),
    ]);
    if let Some(email) = email_hint {
        url.query_pairs_mut().append_pair("login_hint", email);
    }
    ready(url.as_str(), seconds)?;
    let code = timeout(
        Duration::from_secs(seconds),
        callback(listener, &redirect, &state),
    )
    .await
    .context("Authentication timed out")??;
    let client = http()?;
    let token = kind
        .exchange(
            ctx,
            &client,
            &[
                ("grant_type", "authorization_code"),
                ("code", &code),
                ("code_verifier", &verifier),
                ("redirect_uri", &redirect),
            ],
        )
        .await?;
    let access = required(&token, "access_token")?;
    let refresh_token = required(&token, "refresh_token")?.to_owned();
    let identity: Value = client
        .get(endpoint(
            "COLAB_OAUTH_USERINFO_URL",
            "https://www.googleapis.com/oauth2/v2/userinfo",
        ))
        .bearer_auth(access)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let email = required(&identity, "email")?.to_owned();
    if let Some(expected) = email_hint {
        ensure!(
            email.eq_ignore_ascii_case(expected),
            "Signed in as {email}, but COLAB_PROFILE is {expected}. Credentials were not saved."
        );
    }
    if matches!(kind, Kind::Colab) {
        let scopes = token["scope"]
            .as_str()
            .map(|value| value.split_whitespace().map(str::to_owned).collect())
            .unwrap_or_else(|| {
                credentials
                    .scopes
                    .iter()
                    .map(|scope| (*scope).to_owned())
                    .collect()
            });
        let session = ColabSession {
            id: Uuid::new_v4().to_string(),
            refresh_token,
            account: Account {
                id: email.clone(),
                label: identity["name"].as_str().unwrap_or(&email).to_owned(),
            },
            scopes,
        };
        write_json(&kind.path(ctx), &session)?;
    } else {
        write_json(
            &kind.path(ctx),
            &DriveSession {
                refresh_token,
                client_id: credentials.id,
                email: Some(email.clone()),
            },
        )?;
    }
    Ok(email)
}

async fn callback(listener: TcpListener, redirect: &str, state: &str) -> Result<String> {
    loop {
        let (mut socket, _) = listener.accept().await?;
        let mut data = Vec::new();
        let request = timeout(Duration::from_secs(2), async {
            while data.len() < 8192 && !data.ends_with(b"\r\n\r\n") {
                data.push(socket.read_u8().await?);
            }
            Ok::<_, io::Error>(())
        })
        .await;
        if !matches!(request, Ok(Ok(()))) {
            continue;
        }
        let request = String::from_utf8_lossy(&data);
        let mut parts = request.split_whitespace();
        let callback = (parts.next() == Some("GET"))
            .then(|| parts.next())
            .flatten()
            .filter(|path| path.starts_with('/') && !path.starts_with("//"))
            .and_then(|path| Url::parse(&format!("{redirect}{path}")).ok())
            .filter(|url| {
                url.path() == "/"
                    && url
                        .query_pairs()
                        .any(|(key, value)| key == "state" && value == state)
            });
        let code = callback
            .as_ref()
            .and_then(|url| url.query_pairs().find(|(key, _)| key == "code"))
            .map(|(_, code)| code.into_owned())
            .filter(|code| !code.is_empty());
        let denied = callback
            .as_ref()
            .is_some_and(|url| url.query_pairs().any(|(key, _)| key == "error"));
        let (status, body) = if code.is_some() {
            (
                "200 OK",
                "Authentication received. You can close this tab and return to the terminal.",
            )
        } else {
            ("400 Bad Request", "Invalid OAuth callback.")
        };
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = timeout(
            Duration::from_secs(2),
            socket.write_all(response.as_bytes()),
        )
        .await;
        if let Some(code) = code {
            return Ok(code);
        }
        if denied {
            bail!("Google OAuth consent was denied");
        }
    }
}

pub fn open_browser(url: &str) {
    if !Url::parse(url)
        .is_ok_and(|url| matches!(url.scheme(), "http" | "https") && url.host().is_some())
    {
        return;
    }
    #[cfg(target_os = "windows")]
    let mut command = {
        let mut command = Process::new("rundll32.exe");
        command.arg("url.dll,FileProtocolHandler");
        command
    };
    #[cfg(target_os = "macos")]
    let mut command = Process::new("open");
    #[cfg(all(unix, not(target_os = "macos")))]
    let mut command = Process::new("xdg-open");
    let _ = detach(&mut command).arg(url).spawn();
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpStream;

    #[tokio::test]
    async fn loopback_ignores_wrong_nonce_and_accepts_matching_callback() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            callback(listener, &format!("http://{address}"), "nonce=test").await
        });
        for (state, expected) in [("wrong", "400"), ("nonce%3Dtest", "200")] {
            let mut socket = TcpStream::connect(address).await.unwrap();
            socket
                .write_all(format!("GET /?state={state}&code=a%2Bb HTTP/1.1\r\n\r\n").as_bytes())
                .await
                .unwrap();
            let mut response = String::new();
            socket.read_to_string(&mut response).await.unwrap();
            assert!(response.starts_with(&format!("HTTP/1.1 {expected}")));
        }
        assert_eq!(task.await.unwrap().unwrap(), "a+b");
    }
}
