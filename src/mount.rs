use crate::{
    auth::{self, Kind},
    config::Context,
    execution,
    jupyter::Jupyter,
    runtime::{self, Api, Target},
};
use anyhow::{Context as _, Result};
use clap::{Args, Subcommand};
use serde_json::json;
use std::time::Duration;
use tokio::time::timeout;

#[derive(Args)]
pub struct Options {
    #[command(flatten)]
    target: Target,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Authorize automatic Drive mounting
    Login,
    /// Remove stored Drive mount credentials
    Logout,
    /// Show Drive mount authorization
    Status,
}

pub async fn run(ctx: &Context, options: Options) -> Result<()> {
    let kind = Kind::Mount;
    if let Some(command) = options.command {
        return auth::run(
            ctx,
            kind,
            match command {
                Command::Login => auth::Command::Login,
                Command::Logout => auth::Command::Logout,
                Command::Status => auth::Command::Status,
            },
        )
        .await;
    }
    let credentials = kind.credentials()?;
    let api = Api::new(ctx)?;
    let server = api.ready_server(api.target(&options.target).await?).await?;
    let refresh_token = kind.refresh_token(ctx)?;
    let tokens = kind.tokens(ctx, &api.http).await?;
    let token = runtime::string(&tokens, "access_token")?;
    let email = kind.email(ctx).context(
        "Drive mount account has no email. Reauthorize with 'colab-rs drive-mount login'.",
    )?;
    let scopes = credentials.scopes.join(" ");
    let script = script(&[
        ("accessToken", token),
        ("refreshToken", &refresh_token),
        ("clientId", &credentials.id),
        ("clientSecret", &credentials.secret),
        ("email", &email),
        ("scopes", &scopes),
    ])?;
    let jupyter = Jupyter::colab(&server)?;
    let kernel = jupyter
        .named_kernel("python3", "colab-cli-drive-mount")
        .await?;
    timeout(
        Duration::from_secs(150),
        execution::direct(
            &jupyter,
            &kernel,
            &script,
            None,
            execution::DirectMode::Private,
            |_| Ok(()),
        ),
    )
    .await
    .context("Drive mount timed out")?
    .context("Drive mount failed")?;
    let mut result =
        json!({"command":"drive-mount", "endpoint":server.endpoint, "mountPath":"/content/drive"});
    let missing = auth::missing_scopes(&credentials, &tokens);
    if !missing.is_empty() {
        result["warning"] = json!(format!(
            "Drive mount credentials lack {}. Run 'colab-rs drive-mount login' to re-authorize.",
            missing.join(", ")
        ));
    }
    ctx.output(&result, || {
        println!("Google Drive mounted at /content/drive");
        if let Some(warning) = result["warning"].as_str() {
            eprintln!("{warning}");
        }
    });
    Ok(())
}

fn script(fields: &[(&str, &str)]) -> Result<String> {
    let mut parts = include_str!("drive_mount.py").split("@@");
    let mut result = String::from(parts.next().unwrap_or_default());
    while let Some(key) = parts.next() {
        let value = fields
            .iter()
            .find(|(name, _)| *name == key)
            .with_context(|| format!("Missing mount script field {key}"))?
            .1;
        result.push_str(&serde_json::to_string(value)?);
        result.push_str(parts.next().context("Incomplete mount template")?);
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_credentials_as_python_string_literals() {
        let script = script(&[
            ("accessToken", "a\"b\n@@email@@"),
            ("refreshToken", "r"),
            ("clientId", "i"),
            ("clientSecret", "s"),
            ("email", "mail"),
            ("scopes", "drive"),
        ])
        .unwrap();
        assert!(script.contains(r#"_ACCESS_TOKEN = "a\"b\n@@email@@""#));
        assert!(script.contains("_USER_EMAIL = \"mail\""));
        assert!(!script.contains("@@clientSecret@@"));
    }
}
