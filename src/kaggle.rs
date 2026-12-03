use crate::{
    Command, auth,
    config::Context,
    execution, forward,
    jupyter::{Jupyter, segment},
    runtime, transfer,
};
use anyhow::{Context as _, Result, bail, ensure};
use percent_encoding::percent_decode_str;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use std::time::Duration;
use url::{Url, form_urlencoded};

const ENV: &str = "COLAB_KAGGLE_URL";
const LAYOUT: &str = r#"
import os as _o
for _n in ('content', 'tmp'):
    _p = '/kaggle/working/' + _n
    if not _o.path.lexists(_p):
        _o.symlink('/' + _n, _p)
    if _o.path.realpath(_p) != '/' + _n:
        raise RuntimeError(_p + ' exists and does not point to /' + _n)
del _o, _n, _p
"#;

struct Target {
    base: Url,
    session: String,
}

enum Parsed {
    Path(Target),
    Query { origin: Url, token: String },
}

fn url(raw: &str) -> Result<Url> {
    Url::parse(raw).with_context(|| format!("{ENV} is not a valid URL"))
}

fn parse(raw: &str) -> Result<Parsed> {
    let mut parsed = url(raw.trim())?;
    let get_inner = |params: form_urlencoded::Parse<'_>| {
        params
            .into_iter()
            .find_map(|(key, value)| (key == "connectLocal").then(|| value.into_owned()))
    };
    let inner = get_inner(parsed.query_pairs()).or_else(|| {
        parsed
            .fragment()
            .and_then(|fragment| get_inner(form_urlencoded::parse(fragment.as_bytes())))
    });
    if let Some(inner) = inner.filter(|value| !value.is_empty()) {
        parsed = url(&inner)?;
    }
    ensure!(
        parsed.scheme() == "https"
            && parsed.host().is_some()
            && parsed.username().is_empty()
            && parsed.password().is_none(),
        "{ENV} must be an https:// URL"
    );
    let origin = url(&parsed.origin().ascii_serialization())?;
    if let Some(target) = from_path(&origin, parsed.path())? {
        return Ok(Parsed::Path(target));
    }
    if let Some((_, token)) = parsed
        .query_pairs()
        .find(|(key, value)| key == "token" && !value.is_empty())
    {
        return Ok(Parsed::Query {
            origin,
            token: token.into_owned(),
        });
    }
    bail!(
        "{ENV} is not a Kaggle Jupyter Server URL. Copy the 'VSCode Compatible URL' from the Kaggle editor."
    );
}

fn from_path(origin: &Url, path: &str) -> Result<Option<Target>> {
    let Some(path) = path.strip_prefix("/k/") else {
        return Ok(None);
    };
    let mut parts = path.split('/');
    let (Some(session), Some(token), Some("proxy")) = (parts.next(), parts.next(), parts.next())
    else {
        return Ok(None);
    };
    if session.is_empty() || token.is_empty() {
        return Ok(None);
    }
    let decoded = percent_decode_str(session)
        .decode_utf8()
        .context("Invalid Kaggle session ID")?
        .into_owned();
    ensure!(
        !decoded.chars().any(char::is_control),
        "Invalid Kaggle session ID"
    );
    Ok(Some(Target {
        base: origin.join(&format!("/k/{session}/{token}/proxy/"))?,
        session: decoded,
    }))
}

fn find_target(origin: &Url, text: &str) -> Result<Option<Target>> {
    for (offset, _) in text.match_indices("/k/") {
        let path = text[offset..]
            .split(|ch: char| ch.is_whitespace() || matches!(ch, '"' | '\'' | '<' | '>'))
            .next()
            .unwrap_or("");
        if let Some(target) = from_path(origin, path)? {
            return Ok(Some(target));
        }
    }
    Ok(None)
}

async fn resolve(raw: &str) -> Result<Target> {
    match parse(raw)? {
        Parsed::Path(target) => Ok(target),
        Parsed::Query { origin, token } => {
            let mut request = origin.join("api/kernelspecs")?;
            request.query_pairs_mut().append_pair("token", &token);
            let response = auth::http()?
                .get(request)
                .timeout(Duration::from_secs(45))
                .send()
                .await
                .map_err(reqwest::Error::without_url)?;
            if !response.status().is_success() {
                return Err(unreachable_session(response.status()));
            }
            find_target(
                &origin,
                &response.text().await.map_err(reqwest::Error::without_url)?,
            )?
            .with_context(|| {
                format!("Could not derive the session from {ENV}. Use the 'VSCode Compatible URL'.")
            })
        }
    }
}

fn unreachable_session(status: StatusCode) -> anyhow::Error {
    anyhow::anyhow!(
        "Kaggle session is unreachable (HTTP {status}). Start the notebook session again and update {ENV} with a fresh URL."
    )
}

fn unsupported(name: &str) -> anyhow::Error {
    anyhow::anyhow!("{name} is unsupported in Kaggle mode. Unset {ENV} to use Colab.")
}

fn validate(command: &Command) -> Result<()> {
    let endpoint = match command {
        Command::Exec(options) => {
            if let Some(action) = &options.action {
                let name = match action {
                    execution::Action::Attach { .. } => "attach",
                    execution::Action::List(_) => "list",
                    execution::Action::Send { .. } => "send",
                    execution::Action::Clear { .. } => "clear",
                };
                return Err(unsupported(&format!("exec {name}")));
            }
            if options.background {
                return Err(unsupported("exec --background"));
            }
            &options.target.endpoint
        }
        Command::Fs { command } => &command.target().endpoint,
        Command::PortForward {
            command: forward::Command::Create { target, .. },
        } => &target.endpoint,
        Command::PortForward { command } => {
            return Err(unsupported(match command {
                forward::Command::List(_) => "port-forward list",
                forward::Command::Close { .. } => "port-forward close",
                _ => unreachable!(),
            }));
        }
        Command::Runtime {
            command: runtime::Command::List,
        } => return Ok(()),
        Command::Runtime {
            command: runtime::Command::Resources(target) | runtime::Command::Restart(target),
        } => &target.endpoint,
        Command::Runtime { command } => {
            return Err(unsupported(match command {
                runtime::Command::Create { .. } => "runtime create",
                runtime::Command::Destroy(_) => "runtime destroy",
                runtime::Command::Available => "runtime available",
                runtime::Command::Versions => "runtime versions",
                runtime::Command::Note { .. } => "runtime note",
                _ => unreachable!(),
            }));
        }
        Command::Auth { .. } => return Err(unsupported("auth")),
        Command::Drive { .. } => return Err(unsupported("drive")),
        Command::DriveMount(_) => return Err(unsupported("drive-mount")),
        Command::Shell(_) => return Err(unsupported("shell")),
        Command::Usage => return Err(unsupported("usage")),
        _ => return Err(unsupported("worker commands")),
    };
    ensure!(
        endpoint.is_none(),
        "-e/--endpoint cannot be used in Kaggle mode. {ENV} selects the target."
    );
    Ok(())
}

pub async fn run(ctx: &Context, raw: &str, command: Command) -> Result<()> {
    validate(&command)?;
    let target = resolve(raw).await?;
    let endpoint = format!("kaggle-{}", target.session);
    let jupyter = Jupyter::new(target.base.as_str(), None)?;
    eprintln!("[kaggle] session {}", target.session);
    let result = dispatch(ctx, command, &target, &endpoint, &jupyter).await;
    match result {
        Err(error) => {
            if let Some(status) = error
                .downcast_ref::<reqwest::Error>()
                .and_then(reqwest::Error::status)
                && matches!(status.as_u16(), 401 | 403 | 404 | 502 | 503 | 504)
            {
                return Err(unreachable_session(status));
            }
            Err(error)
        }
        Ok(()) => Ok(()),
    }
}

async fn dispatch(
    ctx: &Context,
    command: Command,
    target: &Target,
    endpoint: &str,
    jupyter: &Jupyter,
) -> Result<()> {
    match command {
        Command::Exec(options) => {
            let code = execution::read_code(options.code, options.file)?;
            let output = options
                .output_dir
                .map(|path| execution::output_dir(Some(path), ctx, endpoint))
                .transpose()?;
            let kernel = jupyter.kernel("python3").await?;
            prepare_layout(jupyter, Some(&kernel)).await?;
            execution::direct(
                jupyter,
                &kernel,
                &code,
                output.as_deref(),
                execution::DirectMode::Recoverable,
                execution::render,
            )
            .await?;
        }
        Command::Fs { command } => {
            prepare_layout(jupyter, None).await?;
            transfer::on_jupyter(ctx, jupyter, command, true).await?;
        }
        Command::PortForward {
            command: forward::Command::Create { spec, tls, .. },
        } => {
            jupyter.send(Method::GET, "api/status", None).await?;
            forward::foreground(ctx, forward::Spec::parse(&spec)?, &target.base, tls).await?;
        }
        Command::Runtime {
            command: runtime::Command::Resources(_),
        } => {
            let data = jupyter
                .send(Method::GET, "api/colab/resources", None)
                .await?;
            runtime::resources(ctx, endpoint, data);
        }
        Command::Runtime {
            command: runtime::Command::List,
        } => {
            let (status, kernel) = tokio::try_join!(
                jupyter.send(Method::GET, "api/status", None),
                cli_kernel(jupyter)
            )?;
            let cli = kernel.map(|kernel| json!({"id": kernel["id"], "state": kernel["execution_state"].as_str().unwrap_or("unknown")}));
            let mut row = json!({"endpoint":endpoint, "kind":"kaggle", "sessionId":target.session, "cliKernel":cli});
            for (from, to) in [
                ("started", "started"),
                ("last_activity", "lastActivity"),
                ("kernels", "kernels"),
            ] {
                if let Some(value) = status.get(from) {
                    row[to] = value.clone();
                }
            }
            ctx.output(json!({"command":"runtime.list","runtimes":[row]}), || {
                println!(
                    "Kaggle session {}\n  Started: {}\n  Last activity: {}\n  Kernels: {}",
                    target.session,
                    runtime::display(&row["started"]),
                    runtime::display(&row["lastActivity"]),
                    row["kernels"]
                );
                if let Some(id) = row["cliKernel"]["id"].as_str() {
                    println!(
                        "  CLI kernel: {id} ({})",
                        runtime::display(&row["cliKernel"]["state"])
                    );
                } else {
                    println!("  CLI kernel: none (created on first exec)");
                }
            });
        }
        Command::Runtime {
            command: runtime::Command::Restart(_),
        } => {
            let kernel = cli_kernel(jupyter).await?;
            if let Some(id) = kernel.as_ref().and_then(|kernel| kernel["id"].as_str()) {
                let request = jupyter
                    .request(
                        Method::POST,
                        &format!("api/kernels/{}/restart", segment(id)),
                    )?
                    .timeout(Duration::from_secs(120));
                runtime::response(request).await?;
            }
            let restarted = kernel.is_some();
            ctx.output(
                json!({"command":"runtime.restart", "endpoint":endpoint, "restarted":restarted}),
                || {
                    println!(
                        "{}",
                        if restarted {
                            "Kernel restarted"
                        } else {
                            "No CLI kernel yet, nothing to restart"
                        }
                    );
                },
            );
        }
        _ => unreachable!("Kaggle command gate"),
    }
    Ok(())
}

async fn cli_kernel(jupyter: &Jupyter) -> Result<Option<Value>> {
    let sessions = jupyter.send(Method::GET, "api/sessions", None).await?;
    let sessions = sessions.as_array().context("Invalid Kaggle session list")?;
    Ok(sessions
        .iter()
        .find(|session| matches!(session["path"].as_str(), Some("/colab-cli" | "colab-cli")))
        .and_then(|session| session.get("kernel"))
        .filter(|kernel| kernel.is_object())
        .cloned())
}

async fn prepare_layout(jupyter: &Jupyter, kernel: Option<&str>) -> Result<()> {
    let mut needs_layout = false;
    for name in ["content", "tmp"] {
        match jupyter
            .send(Method::GET, &format!("api/contents/{name}?content=0"), None)
            .await
        {
            Ok(meta) if meta["type"] == "directory" => (),
            Ok(_) => needs_layout = true,
            Err(error) if runtime::status(&error, StatusCode::NOT_FOUND) => needs_layout = true,
            Err(error) => return Err(error),
        }
    }
    if !needs_layout {
        return Ok(());
    }
    let owned;
    let kernel = if let Some(kernel) = kernel {
        kernel
    } else {
        owned = jupyter.kernel("python3").await?;
        &owned
    };
    execution::direct(
        jupyter,
        kernel,
        LAYOUT,
        None,
        execution::DirectMode::Plain,
        |event| {
            if event["header"]["msg_type"] == "error" {
                bail!(
                    "Failed to prepare Kaggle file layout: {}",
                    runtime::display(&event["content"]["evalue"])
                );
            }
            Ok(())
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn accepts_kaggle_path_query_and_embedded_urls() {
        let base = "https://example.test/k/17/secret/proxy";
        let Parsed::Path(path) = parse(&format!("  {base}/api/status  ")).unwrap() else {
            panic!("expected path")
        };
        assert_eq!(path.base.as_str(), format!("{base}/"));
        assert_eq!(path.session, "17");
        let embedded = "https://example.test/?token=sec%2Bret";
        let encoded = form_urlencoded::Serializer::new(String::new())
            .append_pair("connectLocal", embedded)
            .finish();
        for separator in ["?", "#"] {
            let link = format!("https://colab.research.google.com/notebook{separator}{encoded}");
            let Parsed::Query { origin, token } = parse(&link).unwrap() else {
                panic!("expected query")
            };
            assert_eq!(origin.as_str(), "https://example.test/");
            assert_eq!(token, "sec+ret");
        }
        let path = find_target(
            &url("https://example.test/").unwrap(),
            r#"{"logo":"/k/17/secret/proxy/kernelspecs/logo.png"}"#,
        )
        .unwrap()
        .unwrap();
        assert_eq!(path.base.as_str(), format!("{base}/"));
        assert!(parse("http://example.test/?token=t").is_err());
        assert!(parse("https://example.test/").is_err());
    }

    #[test]
    fn gates_colab_commands_before_connecting() {
        for args in [
            &["usage"][..],
            &["exec", "-b", "pass"],
            &["runtime", "resources", "-e", "x"],
            &["pf", "close", "--all"],
        ] {
            let cli =
                crate::Cli::try_parse_from(std::iter::once("colab-rs").chain(args.iter().copied()))
                    .unwrap();
            assert!(validate(&cli.command).is_err());
        }
        for args in [
            &["runtime", "list"][..],
            &["exec", "print(1)"],
            &["pf", "create", "80"],
        ] {
            let cli =
                crate::Cli::try_parse_from(std::iter::once("colab-rs").chain(args.iter().copied()))
                    .unwrap();
            assert!(validate(&cli.command).is_ok());
        }
    }
}
