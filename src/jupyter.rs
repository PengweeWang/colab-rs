use crate::{
    auth,
    runtime::{self, PROXY_HEADER, Server, response, string},
};
use anyhow::{Context as _, Result, bail, ensure};
use futures::{SinkExt, StreamExt};
use reqwest::{Client, Method, RequestBuilder, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use url::Url;
use uuid::Uuid;

pub type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[derive(Clone)]
pub struct Jupyter {
    pub client: Client,
    pub base: Url,
    pub token: Option<String>,
}

impl Jupyter {
    pub fn colab(server: &Server) -> Result<Self> {
        Self::new(&server.proxy_url, Some(server.token.clone()))
    }

    pub fn new(base: &str, token: Option<String>) -> Result<Self> {
        let base = Url::parse(&format!("{}/", base.trim_end_matches('/')))?;
        ensure!(
            matches!(base.scheme(), "http" | "https")
                && base.host().is_some()
                && base.query().is_none()
                && base.fragment().is_none(),
            "Invalid Jupyter base URL"
        );
        Ok(Self {
            client: auth::http()?,
            base,
            token,
        })
    }

    pub fn request(&self, method: Method, path: &str) -> Result<RequestBuilder> {
        let mut req = self.client.request(method, self.base.join(path)?);
        if let Some(token) = &self.token {
            req = req
                .header(PROXY_HEADER, token)
                .header("X-Colab-Client-Agent", "vscode");
        }
        Ok(req)
    }

    pub async fn send(&self, method: Method, path: &str, data: Option<Value>) -> Result<Value> {
        let mut request = self.request(method, path)?;
        if let Some(data) = data {
            request = request.json(&data);
        }
        response(request).await
    }

    pub async fn kernel(&self, preferred: &str) -> Result<String> {
        self.named_kernel(preferred, "colab-cli").await
    }

    pub async fn named_kernel(&self, preferred: &str, session_name: &str) -> Result<String> {
        let name = if preferred == "r" { "ir" } else { preferred };
        let sessions = self.send(Method::GET, "api/sessions", None).await?;
        let sessions = sessions
            .as_array()
            .context("Invalid Jupyter session list")?;
        if let Some(session) = sessions
            .iter()
            .find(|model| model["name"] == session_name && model["kernel"]["name"] == name)
        {
            return Ok(string(&session["kernel"], "id")?.to_owned());
        }
        let session = self.send(Method::POST, "api/sessions", Some(json!({
            "name": session_name, "path": format!("/{session_name}"), "type": "console", "kernel": {"id": "", "name": name}
        }))).await?;
        Ok(string(&session["kernel"], "id")?.to_owned())
    }

    pub async fn connection(&self, path: &str) -> Result<Socket> {
        let mut url = self.base.join(path)?;
        let scheme = if url.scheme() == "https" { "wss" } else { "ws" };
        url.set_scheme(scheme)
            .map_err(|()| anyhow::anyhow!("Invalid WebSocket scheme"))?;
        let result = async {
            let mut request = url.as_str().into_client_request()?;
            if let Some(token) = &self.token {
                request.headers_mut().insert(
                    PROXY_HEADER
                        .to_ascii_lowercase()
                        .parse::<reqwest::header::HeaderName>()?,
                    token.parse()?,
                );
                request
                    .headers_mut()
                    .insert("x-colab-client-agent", "vscode".parse()?);
            }
            Ok::<_, anyhow::Error>(connect_async(request).await?.0)
        };
        timeout(Duration::from_secs(15), result)
            .await
            .context("Jupyter WebSocket connection timed out")?
            .context("Connecting to Jupyter WebSocket")
    }

    pub async fn open_kernel(&self, id: &str, session: &str) -> Result<Socket> {
        self.connection(&format!(
            "api/kernels/{}/channels?session_id={}",
            segment(id),
            segment(session)
        ))
        .await
    }

    pub async fn interrupt(&self, id: &str) -> Result<()> {
        self.send(
            Method::POST,
            &format!("api/kernels/{}/interrupt", segment(id)),
            None,
        )
        .await?;
        Ok(())
    }

    pub async fn ready(&self, kernel: &str, session: &str) -> Result<Socket> {
        let mut socket = self.open_kernel(kernel, session).await?;
        timeout(Duration::from_secs(30), async {
            let probe = Uuid::new_v4().to_string();
            send(
                &mut socket,
                message(
                    session,
                    &probe,
                    "shell",
                    "kernel_info_request",
                    json!({}),
                    json!({}),
                ),
            )
            .await?;
            loop {
                let reply = receive(&mut socket).await?;
                if reply["parent_header"]["msg_id"] == probe
                    && reply["header"]["msg_type"] == "kernel_info_reply"
                {
                    return Ok::<_, anyhow::Error>(socket);
                }
            }
        })
        .await
        .context("Kernel readiness probe timed out")?
    }

    pub async fn install_journal(&self, socket: &mut Socket, session: &str) -> Result<()> {
        let code = format!(
            "{}\n_colab_cli_install_journal({})\ndel _colab_cli_install_journal",
            include_str!("kernel_journal.py"),
            serde_json::to_string(session)?
        );
        let id = Uuid::new_v4().to_string();
        timeout(Duration::from_secs(30), async {
            send(socket, execute(session, &id, &code, true)).await?;
            let mut done = Completion::default();
            loop {
                let event = receive(socket).await?;
                if event["parent_header"]["msg_id"] != id {
                    continue;
                }
                done.apply(&event);
                if done.failed {
                    bail!(
                        "Kernel journal installation failed: {}",
                        runtime::display(&event["content"]["evalue"])
                    );
                }
                if done.finished() {
                    return Ok(());
                }
            }
        })
        .await
        .context("Kernel journal installation timed out")?
    }

    pub async fn journal(&self, session: &str, id: &str, after: u64) -> Result<Vec<Value>> {
        let path = format!(
            "api/contents/tmp/colab-cli-journal-v1/{}/{}",
            segment(session),
            segment(id)
        );
        let directory = match self.send(Method::GET, &path, None).await {
            Ok(value) => value,
            Err(error) if runtime::status(&error, StatusCode::NOT_FOUND) => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        let contents = directory["content"]
            .as_array()
            .context("Invalid execution journal directory")?;
        if contents.iter().any(|entry| entry["name"] == "FAILED") {
            return Err(Integrity("Remote execution journal failed").into());
        }
        let mut files: Vec<_> = contents
            .iter()
            .filter_map(|entry| entry["name"].as_str())
            .filter(|name| journal_segment(name).is_some())
            .collect();
        files.sort_unstable();
        let start = files
            .partition_point(|name| journal_segment(name).is_some_and(|first| first <= after))
            .saturating_sub(1);
        let mut records = Vec::new();
        for file in &files[start..] {
            let data = self
                .send(
                    Method::GET,
                    &format!("{path}/{file}?format=text&type=file"),
                    None,
                )
                .await?;
            let text = data["content"]
                .as_str()
                .ok_or(Integrity("Invalid execution journal segment"))?;
            records.extend(
                parse_journal(text)?
                    .into_iter()
                    .filter(|row| row["seq"].as_u64().is_some_and(|seq| seq > after)),
            );
        }
        Ok(records)
    }

    pub async fn remove_journal(&self, session: &str, id: &str) -> Result<()> {
        let path = format!(
            "api/contents/tmp/colab-cli-journal-v1/{}/{}",
            segment(session),
            segment(id)
        );
        let listing = self.send(Method::GET, &path, None).await?;
        let contents = listing["content"]
            .as_array()
            .context("Invalid execution journal directory")?;
        for entry in contents {
            let name = string(entry, "name")?;
            ensure!(
                journal_segment(name).is_some(),
                "Execution journal contains an unexpected file"
            );
            self.send(Method::DELETE, &format!("{path}/{name}"), None)
                .await?;
        }
        self.send(Method::DELETE, &path, None).await?;
        Ok(())
    }
}

#[derive(Debug)]
pub struct Integrity(pub &'static str);
impl std::fmt::Display for Integrity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for Integrity {}

fn journal_segment(name: &str) -> Option<u64> {
    let digits = name.strip_suffix(".jsonl")?;
    if digits.len() != 12 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

fn parse_journal(text: &str) -> Result<Vec<Value>> {
    text.split_inclusive('\n')
        .filter_map(|line| line.strip_suffix('\n'))
        .filter(|line| !line.is_empty())
        .map(|line| {
            let value: Value = serde_json::from_str(line)
                .map_err(|_| Integrity("Malformed execution journal record"))?;
            if !value["seq"].as_u64().is_some_and(|seq| seq > 0)
                || !value["header"].is_object()
                || !value["content"].is_object()
            {
                return Err(Integrity("Invalid execution journal record").into());
            }
            Ok(value)
        })
        .collect()
}

pub fn segment(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes())
        .collect::<String>()
        .replace('+', "%20")
}

pub fn message(
    session: &str,
    id: &str,
    channel: &str,
    kind: &str,
    content: Value,
    metadata: Value,
) -> Value {
    json!({"header": {"msg_id": id, "session": session, "msg_type": kind, "username": "colab-cli", "version": "5.3", "date": chrono::Utc::now().to_rfc3339()},
        "parent_header": {}, "metadata": metadata, "channel": channel, "content": content})
}

pub fn execute(session: &str, id: &str, code: &str, silent: bool) -> Value {
    message(
        session,
        id,
        "shell",
        "execute_request",
        json!({
            "code": code, "silent": silent, "store_history": !silent, "user_expressions": {}, "allow_stdin": !silent, "stop_on_error": !silent
        }),
        json!({}),
    )
}

pub async fn send(socket: &mut Socket, message: Value) -> Result<()> {
    socket
        .send(Message::Text(serde_json::to_string(&message)?.into()))
        .await?;
    Ok(())
}

pub async fn receive(socket: &mut Socket) -> Result<Value> {
    while let Some(frame) = socket.next().await {
        match frame? {
            Message::Text(text) => {
                return Ok(serde_json::from_str(text.as_str()).context("Invalid Jupyter frame")?);
            }
            Message::Binary(data) => return decode_binary(&data),
            Message::Ping(payload) => socket.send(Message::Pong(payload)).await?,
            Message::Pong(_) => return Ok(Value::Null),
            Message::Close(_) => break,
            _ => (),
        }
    }
    bail!("Jupyter WebSocket disconnected")
}

// Jupyter's legacy binary format starts with a big-endian table of buffer offsets.
fn decode_binary(data: &[u8]) -> Result<Value> {
    let word = |offset: usize| {
        data.get(offset..offset + 4)
            .and_then(|bytes| bytes.try_into().ok())
            .map(u32::from_be_bytes)
            .map(|n| n as usize)
    };
    let count = word(0).context("Missing Jupyter frame buffer count")?;
    ensure!(
        count > 0 && count < data.len() / 4,
        "Invalid Jupyter frame buffer count"
    );
    let start = word(4).context("Missing Jupyter frame offset")?;
    let end = if count > 1 {
        word(8).context("Missing Jupyter buffer offset")?
    } else {
        data.len()
    };
    ensure!(
        start >= (count + 1) * 4,
        "Invalid Jupyter frame header offset"
    );
    Ok(serde_json::from_slice(
        data.get(start..end)
            .context("Invalid Jupyter frame offsets")?,
    )?)
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Completion {
    pub reply: bool,
    pub idle: bool,
    pub failed: bool,
}

impl Completion {
    pub fn apply(&mut self, value: &Value) {
        match runtime::display(&value["header"]["msg_type"]) {
            "status" if value["content"]["execution_state"] == "idle" => self.idle = true,
            "execute_reply" => {
                self.reply = true;
                self.failed |= value["content"]["status"] != "ok";
            }
            "error" => self.failed = true,
            _ => (),
        }
    }
    pub fn finished(&self) -> bool {
        self.reply && self.idle
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn journal_tolerates_only_incomplete_final_line() {
        let row = r#"{"seq":1,"header":{},"content":{}}"#;
        assert!(parse_journal(&format!("{row}\ncorrupt")).is_ok());
        assert!(parse_journal(&format!("{row}\ncorrupt\n")).is_err());
        assert_eq!(parse_journal(&format!("{row}\n")).unwrap().len(), 1);
    }

    #[test]
    fn finish_requires_both_idle_and_reply() {
        let mut completion = Completion::default();
        completion
            .apply(&json!({"header":{"msg_type":"status"},"content":{"execution_state":"idle"}}));
        assert!(!completion.finished());
        completion
            .apply(&json!({"header":{"msg_type":"execute_reply"},"content":{"status":"error"}}));
        assert!(completion.finished() && completion.failed);
    }
}
