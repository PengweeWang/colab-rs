use crate::{
    config::Context,
    execution,
    jupyter::{Jupyter, segment},
    runtime::{self, Api, Target},
};
use anyhow::{Context as _, Result, bail, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use clap::Subcommand;
use futures::{StreamExt, TryStreamExt, stream};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use std::{
    fs,
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::sleep;
use uuid::Uuid;

const DIRECT: u64 = 20 * 1024 * 1024;
const MAXIMUM: u64 = 500 * 1024 * 1024;
const STAGING: &str = "content/.colab-transfer-tmp";

#[derive(Subcommand)]
pub enum Command {
    /// Upload a file to the runtime
    Upload {
        local_path: PathBuf,
        #[arg(short, long)]
        remote_path: Option<String>,
        #[command(flatten)]
        target: Target,
    },
    /// Download a file from the runtime
    Download {
        remote_path: String,
        #[arg(short, long)]
        output: Option<PathBuf>,
        #[command(flatten)]
        target: Target,
    },
}

impl Command {
    pub fn target(&self) -> &Target {
        match self {
            Self::Upload { target, .. } | Self::Download { target, .. } => target,
        }
    }
}

pub async fn run(ctx: &Context, command: Command) -> Result<()> {
    let api = Api::new(ctx)?;
    let server = api
        .ready_server(api.target(command.target()).await?)
        .await?;
    on_jupyter(ctx, &Jupyter::colab(&server)?, command, false).await
}

pub async fn on_jupyter(
    ctx: &Context,
    jupyter: &Jupyter,
    command: Command,
    kaggle: bool,
) -> Result<()> {
    match command {
        Command::Upload {
            local_path,
            remote_path,
            ..
        } => {
            let fallback = || {
                local_path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .context("Missing local file name")
            };
            let remote = remote_path
                .as_deref()
                .filter(|name| !name.trim().is_empty())
                .map(Ok)
                .unwrap_or_else(fallback)?;
            let remote = normalize(remote)?;
            let metadata = fs::metadata(&local_path)
                .with_context(|| format!("Reading {}", local_path.display()))?;
            ensure!(metadata.is_file(), "Local path is not a file");
            let size = metadata.len();
            let strategy = strategy(size, kaggle)?;
            if strategy == Strategy::Direct {
                let content = fs::read(&local_path)?;
                ensure!(
                    content.len() as u64 == size,
                    "Source file changed while reading"
                );
                parents(jupyter, &remote).await?;
                put(jupyter, &remote, &content).await?;
            } else {
                upload_chunks(jupyter, &local_path, &remote, size).await?;
            }
            ctx.output(json!({"command": "fs.upload", "localPath": local_path, "remotePath": remote, "sizeBytes": size}),
                || println!("Uploaded {} → /{remote} ({})", local_path.display(), runtime::bytes(size)));
        }
        Command::Download {
            remote_path,
            output,
            ..
        } => {
            let remote = normalize(&remote_path)?;
            let name = remote.rsplit('/').next().context("Missing file name")?;
            let output = output.unwrap_or_else(|| PathBuf::from(name));
            let size = remote_size(jupyter, &remote).await?;
            let strategy = strategy(size, kaggle)?;
            let mut file = Download::new(&output)?;
            if strategy == Strategy::Direct {
                file.write(&get(jupyter, &remote, size).await?)?;
            } else {
                download_chunks(jupyter, &remote, size, &mut file).await?;
            }
            file.publish(size)?;
            ctx.output(json!({"command": "fs.download", "remotePath": remote, "localPath": output, "sizeBytes": size}),
                || println!("Downloaded /{remote} → {} ({})", output.display(), runtime::bytes(size)));
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Strategy {
    Direct,
    Chunked,
}

fn strategy(size: u64, kaggle: bool) -> Result<Strategy> {
    if size <= DIRECT {
        return Ok(Strategy::Direct);
    }
    ensure!(
        !kaggle,
        "Kaggle file transfers are limited to 20 MiB. Use Kaggle datasets for larger files."
    );
    ensure!(
        size <= MAXIMUM,
        "File size {size} bytes exceeds the 500 MiB limit. Use 'colab-rs drive upload' or 'colab-rs drive download'."
    );
    Ok(Strategy::Chunked)
}

fn normalize(path: &str) -> Result<String> {
    let path = path.trim().replace('\\', "/");
    let path = path.trim_start_matches('/');
    ensure!(
        !path.is_empty() && !path.ends_with('/'),
        "Remote file path cannot be empty"
    );
    let parts: Vec<_> = path.split('/').filter(|part| !part.is_empty()).collect();
    ensure!(
        parts
            .iter()
            .all(|part| !matches!(*part, "." | "..") && !part.contains('\0')),
        "Invalid remote path"
    );
    let path = parts.join("/");
    Ok(if path.starts_with("content/") {
        path
    } else {
        format!("content/{path}")
    })
}

fn contents(path: &str) -> String {
    format!(
        "api/contents/{}",
        path.split('/').map(segment).collect::<Vec<_>>().join("/")
    )
}

async fn retry<T, F>(mut operation: impl FnMut() -> F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    for attempt in 0..6 {
        match operation().await {
            Ok(value) => return Ok(value),
            Err(error) if attempt < 5 && transient(&error) => {
                sleep(Duration::from_secs(1 << attempt)).await
            }
            Err(error) => return Err(error),
        }
    }
    unreachable!()
}

pub fn transient(error: &anyhow::Error) -> bool {
    error.downcast_ref::<reqwest::Error>().is_some_and(|error| {
        error.is_connect()
            || error.is_timeout()
            || error.is_body()
            || error
                .status()
                .is_some_and(|status| matches!(status.as_u16(), 408 | 429 | 500 | 502 | 503 | 504))
    })
}

async fn metadata(jupyter: &Jupyter, path: &str) -> Result<Value> {
    let query = format!("{}?content=0", contents(path));
    retry(|| jupyter.send(Method::GET, &query, None)).await
}

async fn remote_size(jupyter: &Jupyter, path: &str) -> Result<u64> {
    let metadata = metadata(jupyter, path).await?;
    ensure!(
        metadata["type"] == "file",
        "Remote path is not a file: {path}"
    );
    metadata["size"]
        .as_u64()
        .with_context(|| format!("Missing file size for {path}"))
}

async fn directory(jupyter: &Jupyter, path: &str) -> Result<()> {
    if path == "content" {
        return Ok(());
    }
    match metadata(jupyter, path).await {
        Ok(value) => ensure!(
            value["type"] == "directory",
            "Remote path exists but is not a directory: {path}"
        ),
        Err(error) if runtime::status(&error, StatusCode::NOT_FOUND) => {
            let path = contents(path);
            retry(|| jupyter.send(Method::PUT, &path, Some(json!({"type": "directory"})))).await?;
        }
        Err(error) => return Err(error),
    }
    Ok(())
}

async fn parents(jupyter: &Jupyter, path: &str) -> Result<()> {
    for (index, _) in path.match_indices('/') {
        directory(jupyter, &path[..index]).await?;
    }
    Ok(())
}

async fn put(jupyter: &Jupyter, path: &str, data: &[u8]) -> Result<()> {
    let url = contents(path);
    let encoded = STANDARD.encode(data);
    let request = jupyter
        .request(Method::PUT, &url)?
        .json(&json!({"type": "file", "format": "base64", "content": encoded}));
    retry(|| async {
        runtime::response(request.try_clone().context("Cannot retry upload request")?).await
    })
    .await?;
    let remote = remote_size(jupyter, path).await?;
    verify_size(data.len() as u64, remote)
}

async fn get(jupyter: &Jupyter, path: &str, expected: u64) -> Result<Vec<u8>> {
    let query = format!("{}?content=1&type=file&format=base64", contents(path));
    let value = retry(|| jupyter.send(Method::GET, &query, None)).await?;
    ensure!(
        value["type"] == "file" && value["format"] == "base64",
        "Invalid Jupyter file model for {path}"
    );
    let content = value["content"]
        .as_str()
        .context("Missing base64 file content")?;
    let data = STANDARD.decode(content)?;
    verify_size(expected, data.len() as u64)?;
    Ok(data)
}

fn verify_size(expected: u64, actual: u64) -> Result<()> {
    ensure!(
        expected == actual,
        "Size mismatch: expected {expected}, got {actual}"
    );
    Ok(())
}

fn plan(total: u64) -> impl Iterator<Item = (u64, u64, u64)> {
    (0..total.div_ceil(DIRECT))
        .map(move |index| (index, index * DIRECT, (total - index * DIRECT).min(DIRECT)))
}

async fn helper(jupyter: &Jupyter, code: &str) -> Result<()> {
    let kernel = jupyter
        .named_kernel("python3", "colab-cli-transfer")
        .await?;
    execution::direct(
        jupyter,
        &kernel,
        code,
        None,
        execution::DirectMode::Plain,
        |event| {
            if event["header"]["msg_type"] == "error" {
                bail!(
                    "{}",
                    event["content"]["evalue"]
                        .as_str()
                        .unwrap_or("Python file operation failed")
                );
            }
            Ok(())
        },
    )
    .await
}

fn literal(path: &str) -> String {
    serde_json::to_string(path).expect("JSON string")
}

async fn upload_chunks(jupyter: &Jupyter, local: &Path, remote: &str, size: u64) -> Result<()> {
    let stage = format!("{STAGING}/upload-{}", Uuid::new_v4());
    directory(jupyter, STAGING).await?;
    directory(jupyter, &stage).await?;
    parents(jupyter, remote).await?;
    let result = async {
        stream::iter(plan(size).map(Ok)).try_for_each_concurrent(25, |(index, offset, length)| {
            let stage = &stage;
            async move {
                let mut file = fs::File::open(local)?;
                file.seek(SeekFrom::Start(offset))?;
                let mut data = vec![0; length as usize];
                file.read_exact(&mut data)?;
                put(jupyter, &format!("{stage}/part-{index:06}"), &data).await
            }
        }).await?;
        verify_size(size, fs::metadata(local)?.len())?;
        let command = format!(
            "import os, shutil\n_dir = {}\n_dest = {}\n_temp = os.path.join(_dir, 'assembled')\n\
             with open(_temp, 'wb') as _out:\n    for _index in range({}):\n        with open(os.path.join(_dir, 'part-%06d' % _index), 'rb') as _part:\n            shutil.copyfileobj(_part, _out)\n\
             if os.path.getsize(_temp) != {size}: raise ValueError('Uploaded file size mismatch')\n\
             os.replace(_temp, _dest)\n",
            literal(&format!("/{stage}")), literal(&format!("/{remote}")), size.div_ceil(DIRECT)
        );
        helper(jupyter, &command).await?;
        verify_size(size, remote_size(jupyter, remote).await?)
    }.await;
    cleanup(jupyter, &stage).await;
    result
}

async fn download_chunks(
    jupyter: &Jupyter,
    remote: &str,
    size: u64,
    file: &mut Download,
) -> Result<()> {
    let stage = format!("{STAGING}/download-{}", Uuid::new_v4());
    directory(jupyter, STAGING).await?;
    let command = format!(
        "import os\n_dir = {}\n_source = {}\n\
         os.makedirs(_dir, mode=0o700)\n\
         with open(_source, 'rb') as _in:\n    for _index in range({}):\n        with open(os.path.join(_dir, 'part-%06d' % _index), 'wb') as _part:\n            _part.write(_in.read({DIRECT}))\n\
         if os.path.getsize(_source) != {size}: raise ValueError('Remote file size changed')\n",
        literal(&format!("/{stage}")),
        literal(&format!("/{remote}")),
        size.div_ceil(DIRECT)
    );
    let result = async {
        helper(jupyter, &command).await?;
        let mut parts = stream::iter(plan(size).map(|(index, _, length)| {
            let stage = &stage;
            async move { get(jupyter, &format!("{stage}/part-{index:06}"), length).await }
        }))
        .buffered(25);
        while let Some(part) = parts.try_next().await? {
            file.write(&part)?;
        }
        Ok(())
    }
    .await;
    cleanup(jupyter, &stage).await;
    result
}

async fn cleanup(jupyter: &Jupyter, stage: &str) {
    let path = contents(stage);
    if let Ok(data) = jupyter.send(Method::GET, &path, None).await {
        if let Some(files) = data["content"].as_array() {
            for name in files.iter().filter_map(|file| file["name"].as_str()) {
                if name != "assembled"
                    && !name.strip_prefix("part-").is_some_and(|suffix| {
                        suffix.len() == 6 && suffix.bytes().all(|b| b.is_ascii_digit())
                    })
                {
                    continue;
                }
                let _ = jupyter
                    .send(Method::DELETE, &format!("{path}/{}", segment(name)), None)
                    .await;
            }
        }
        let _ = jupyter.send(Method::DELETE, &path, None).await;
    }
}

pub struct Download {
    dest: PathBuf,
    temp: PathBuf,
    file: Option<fs::File>,
    bytes: u64,
}

impl Download {
    pub fn new(dest: &Path) -> Result<Self> {
        let parent = dest.parent().context("Missing download directory")?;
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
        let temp = parent.join(format!(".colab-{}.part", Uuid::new_v4()));
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(&temp)?;
        Ok(Self {
            dest: dest.to_owned(),
            temp,
            file: Some(file),
            bytes: 0,
        })
    }

    pub fn write(&mut self, data: &[u8]) -> Result<()> {
        self.file
            .as_mut()
            .context("Download is closed")?
            .write_all(data)?;
        self.bytes += data.len() as u64;
        Ok(())
    }

    pub fn publish(mut self, expected: u64) -> Result<()> {
        verify_size(expected, self.bytes)?;
        let file = self.file.take().context("Download is closed")?;
        file.sync_all()?;
        drop(file);
        fs::rename(&self.temp, &self.dest)
            .with_context(|| format!("Publishing {}", self.dest.display()))
    }
}

impl Drop for Download {
    fn drop(&mut self) {
        drop(self.file.take());
        let _ = fs::remove_file(&self.temp);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn validates_paths_and_chunk_boundaries() {
        assert_eq!(
            normalize(r"\content\models\测试.bin").unwrap(),
            "content/models/测试.bin"
        );
        assert_eq!(contents("content/a #?"), "api/contents/content/a%20%23%3F");
        assert!(normalize("content/../item").is_err());
        assert_eq!(strategy(DIRECT, false).unwrap(), Strategy::Direct);
        assert_eq!(strategy(DIRECT + 1, false).unwrap(), Strategy::Chunked);
        assert!(strategy(DIRECT + 1, true).is_err());
        assert!(strategy(MAXIMUM + 1, false).is_err());
        assert_eq!(
            plan(DIRECT + 1).collect::<Vec<_>>(),
            [(0, 0, DIRECT), (1, DIRECT, 1)]
        );
    }

    #[test]
    fn corrupt_download_does_not_replace_existing_file() {
        let dir = std::env::temp_dir().join(format!("colab-download-{}", Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let target = dir.join("result");
        fs::write(&target, b"original").unwrap();
        let mut download = Download::new(&target).unwrap();
        download.write(b"wrong").unwrap();
        assert!(download.publish(7).is_err());
        assert_eq!(fs::read(&target).unwrap(), b"original");
        let mut download = Download::new(&target).unwrap();
        download.write(b"correct").unwrap();
        download.publish(7).unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"correct");
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
        fs::remove_dir_all(dir).unwrap();
    }
}
