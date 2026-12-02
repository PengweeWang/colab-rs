use crate::{
    auth::{self, Kind},
    config::{Context, read_json, write_json},
    execution::lock_file,
    jupyter::segment,
    runtime::{self, display, response, string},
    transfer::transient,
};
use anyhow::{Context as _, Result, bail, ensure};
use clap::Subcommand;
use reqwest::{Client, Method, RequestBuilder, Response, StatusCode, header};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Component, Path, PathBuf},
    time::Duration,
};
use tokio::time::{sleep, timeout};
use url::Url;
use uuid::Uuid;

const FOLDER: &str = "application/vnd.google-apps.folder";
const FIELDS: &str = "id,name,mimeType,size,createdTime,modifiedTime,description,trashed,parents,driveId,md5Checksum,ownedByMe,owners(displayName,emailAddress),capabilities(canCopy,canEdit,canRename,canMoveItemWithinDrive,canMoveItemOutOfDrive)";
const SIMPLE_LIMIT: u64 = 5 * 1024 * 1024;
const CHUNK: u64 = 8 * 1024 * 1024;

#[derive(Subcommand)]
pub enum Command {
    /// Authorize Google Drive access
    Login,
    /// Remove stored Drive authorization
    Logout,
    /// Show Google Drive authorization
    Status,
    /// List files in a folder (use 'shared' for Shared with me)
    List { folder_id: Option<String> },
    /// Show metadata for a file or folder
    Info { item_id: String },
    /// Upload a file
    Upload {
        local_path: PathBuf,
        #[arg(short, long, default_value = "root")]
        parent: String,
    },
    /// Download a file
    Download {
        file_id: String,
        #[arg(short, long)]
        output: Option<PathBuf>,
    },
    /// Create a folder
    Mkdir {
        name: String,
        #[arg(short, long, default_value = "root")]
        parent: String,
    },
    /// Move an item to trash or permanently delete it
    Delete {
        file_id: String,
        #[arg(long)]
        permanent: bool,
    },
    /// Copy a file
    Copy {
        file_id: String,
        #[arg(long, default_value = "root")]
        to: String,
        #[arg(long)]
        name: Option<String>,
    },
    /// Rename a file or folder
    Rename { item_id: String, new_name: String },
    /// Move an item (shared files are copied)
    Move {
        item_id: String,
        #[arg(long)]
        to: String,
    },
}

struct Drive {
    http: Client,
    base: Url,
    token: String,
    email: Option<String>,
}

impl Drive {
    async fn new(ctx: &Context) -> Result<Self> {
        let http = auth::http()?;
        let token = Kind::Drive.access_token(ctx, &http).await?;
        let base = Url::parse(
            &env::var("COLAB_DRIVE_API_DOMAIN")
                .unwrap_or_else(|_| "https://www.googleapis.com/".into()),
        )?;
        let email = Kind::Drive.email(ctx);
        Ok(Self {
            http,
            base,
            token,
            email,
        })
    }

    fn request(&self, method: Method, path: &str) -> Result<RequestBuilder> {
        Ok(self
            .http
            .request(method, self.base.join(path)?)
            .bearer_auth(&self.token))
    }

    fn file(&self, method: Method, id: &str) -> Result<RequestBuilder> {
        ensure!(
            !id.is_empty() && !matches!(id, "." | ".."),
            "Missing Drive item ID"
        );
        self.request(method, &format!("drive/v3/files/{}", segment(id)))
    }

    async fn metadata(&self, id: &str) -> Result<Value> {
        map_file(
            response(
                self.file(Method::GET, id)?
                    .query(&[("fields", FIELDS), ("supportsAllDrives", "true")]),
            )
            .await?,
        )
    }

    async fn query(&self, filter: &str, ordering: &str) -> Result<Vec<Value>> {
        let mut items = Vec::new();
        let mut page = String::new();
        let fields = format!("nextPageToken,files({FIELDS})");
        loop {
            let mut request = self.request(Method::GET, "drive/v3/files")?.query(&[
                ("q", filter),
                ("orderBy", ordering),
                ("fields", fields.as_str()),
                ("pageSize", "100"),
            ]);
            if !page.is_empty() {
                request = request.query(&[("pageToken", &page)]);
            }
            let data = response(request).await?;
            for item in data["files"].as_array().into_iter().flatten() {
                items.push(map_file(item.clone())?);
            }
            let next = display(&data["nextPageToken"]);
            if next.is_empty() {
                return Ok(items);
            }
            ensure!(next != page, "Drive repeated its page cursor");
            page = next.to_owned();
        }
    }

    async fn copy(&self, id: &str, before: &Value, to: &str, name: Option<&str>) -> Result<Value> {
        ensure!(
            before["mimeType"] != FOLDER,
            "Google Drive does not support copying folders"
        );
        ensure!(
            before["capabilities"]["canCopy"] != false,
            "You do not have permission to copy this file"
        );
        let mut body = json!({"parents": [to]});
        if let Some(name) = name {
            body["name"] = json!(name);
        }
        map_file(
            response(
                self.request(
                    Method::POST,
                    &format!("drive/v3/files/{}/copy", segment(id)),
                )?
                .query(&[("fields", FIELDS), ("supportsAllDrives", "true")])
                .json(&body),
            )
            .await?,
        )
    }

    async fn update(&self, id: &str, body: Value, query: &[(&str, &str)]) -> Result<Value> {
        response(
            self.file(Method::PATCH, id)?
                .query(&[("fields", FIELDS), ("supportsAllDrives", "true")])
                .query(query)
                .json(&body),
        )
        .await
    }
}

fn map_file(mut item: Value) -> Result<Value> {
    let object = item
        .as_object_mut()
        .context("Invalid Drive file metadata")?;
    if let Some(owners) = object.remove("owners") {
        for (from, to) in [
            ("emailAddress", "ownerEmail"),
            ("displayName", "ownerDisplayName"),
        ] {
            if let Some(owner) = owners.get(0).and_then(|owner| owner.get(from)) {
                object.insert(to.into(), owner.clone());
            }
        }
    }
    if let Some(size) = object
        .get("size")
        .and_then(Value::as_str)
        .and_then(|size| size.parse::<u64>().ok())
    {
        object.insert("size".into(), json!(size));
    }
    Ok(item)
}

fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}

pub async fn run(ctx: &Context, command: Command) -> Result<()> {
    let auth = match command {
        Command::Login => Some(auth::Command::Login),
        Command::Logout => Some(auth::Command::Logout),
        Command::Status => Some(auth::Command::Status),
        _ => None,
    };
    if let Some(command) = auth {
        return auth::run(ctx, Kind::Drive, command).await;
    }
    let drive = Drive::new(ctx).await?;
    match command {
        Command::List { folder_id } => {
            let parent = folder_id.as_deref().unwrap_or("root");
            let (filter, ordering) = if parent == "shared" {
                (
                    "sharedWithMe = true and trashed = false".into(),
                    "folder,sharedWithMeTime desc,name",
                )
            } else {
                (
                    format!("{} in parents and trashed = false", quote(parent)),
                    "folder,name",
                )
            };
            let mut files = drive.query(&filter, ordering).await?;
            if parent == "root" {
                files.insert(
                    0,
                    json!({"id": "shared", "name": "Shared with me", "mimeType": FOLDER}),
                );
            }
            let files: Vec<_> = files
                .into_iter()
                .map(|mut item| {
                    item.as_object_mut().unwrap().retain(|key, _| {
                        matches!(
                            key.as_str(),
                            "id" | "name"
                                | "mimeType"
                                | "size"
                                | "modifiedTime"
                                | "ownerEmail"
                                | "ownedByMe"
                        )
                    });
                    item
                })
                .collect();
            ctx.output(
                json!({"command": "drive.list", "parentId": parent, "files": files}),
                || {
                    for item in &files {
                        let directory = if item["mimeType"] == FOLDER { "/" } else { "" };
                        let size = item["size"]
                            .as_u64()
                            .map_or_else(String::new, runtime::bytes);
                        println!(
                            "{}\t{}{directory}\t{size}",
                            display(&item["id"]),
                            display(&item["name"])
                        );
                    }
                },
            );
        }
        Command::Info { item_id } => {
            let mut file = drive.metadata(&item_id).await?;
            file["command"] = json!("drive.info");
            ctx.output(&file, || {
                println!("{}", serde_json::to_string_pretty(&file).unwrap())
            });
        }
        Command::Mkdir { name, parent } => {
            let data = response(
                drive
                    .request(Method::POST, "drive/v3/files")?
                    .query(&[("fields", "id")])
                    .json(&json!({"name": name, "mimeType": FOLDER, "parents": [parent]})),
            )
            .await?;
            let id = string(&data, "id")?;
            ctx.output(
                json!({"command": "drive.mkdir", "name": name, "folderId": id, "parentId": parent}),
                || println!("Created folder {name:?} (ID: {id})"),
            );
        }
        Command::Delete { file_id, permanent } => {
            let file = drive.metadata(&file_id).await?;
            ensure!(
                file["ownedByMe"] == true,
                "Cannot delete files you do not own"
            );
            if permanent {
                drive
                    .file(Method::DELETE, &file_id)?
                    .send()
                    .await?
                    .error_for_status()?;
            } else {
                drive
                    .update(&file_id, json!({"trashed": true}), &[])
                    .await?;
            }
            let name = display(&file["name"]);
            ctx.output(json!({"command": "drive.delete", "name": name, "fileId": file_id, "permanent": permanent}),
                || if permanent { println!("Permanently deleted {name:?} ({file_id})"); } else { println!("Moved {name:?} to trash ({file_id})"); });
        }
        Command::Copy { file_id, to, name } => {
            let before = drive.metadata(&file_id).await?;
            let copied = drive.copy(&file_id, &before, &to, name.as_deref()).await?;
            let id = string(&copied, "id")?;
            let name = string(&copied, "name")?;
            let mut result = json!({"command": "drive.copy", "sourceItemId": file_id, "toFolder": to, "newFileId": id, "name": name});
            if let Some(drive_id) = copied["driveId"].as_str() {
                result["driveId"] = json!(drive_id);
            }
            ctx.output(result, || {
                println!("Copied to {to} as {name:?} (new ID: {id})")
            });
        }
        Command::Rename { item_id, new_name } => {
            let before = drive.metadata(&item_id).await?;
            ensure!(
                before["capabilities"]["canRename"] != false,
                "You do not have permission to rename this file"
            );
            let renamed = drive
                .update(&item_id, json!({"name": new_name}), &[])
                .await?;
            let mut result = json!({"command": "drive.rename", "itemId": item_id, "oldName": before["name"], "newName": renamed["name"]});
            if let Some(drive_id) = renamed["driveId"].as_str() {
                result["driveId"] = json!(drive_id);
            }
            ctx.output(result, || {
                println!(
                    "Renamed {:?} to {new_name:?} ({item_id})",
                    display(&before["name"])
                )
            });
        }
        Command::Move { item_id, to } => {
            let file = drive.metadata(&item_id).await?;
            let dest = drive.metadata(&to).await?;
            ensure!(dest["mimeType"] == FOLDER, "Destination is not a folder");
            ensure!(
                file["driveId"].is_null() && dest["driveId"].is_null(),
                "Moving items into, out of, or within a Shared Drive is unsupported"
            );
            let name = display(&file["name"]);
            if file["ownedByMe"] == false {
                let copied = drive.copy(&item_id, &file, &to, None).await?;
                let id = string(&copied, "id")?;
                let mut result = json!({"command": "drive.move", "mode": "copied", "itemId": item_id, "name": name, "toFolder": to, "newFileId": id});
                if let Some(owner) = file["ownerEmail"].as_str() {
                    result["ownerEmail"] = json!(owner);
                }
                ctx.output(result, || {
                    println!("Copied {name:?} into {to} (new ID: {id})")
                });
            } else {
                let dest = dest["id"].as_str().unwrap_or(&to);
                let parents = file["parents"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .filter(|parent| *parent != dest)
                    .collect::<Vec<_>>()
                    .join(",");
                let mut query = vec![("addParents", dest)];
                if !parents.is_empty() {
                    query.push(("removeParents", &parents));
                }
                drive.update(&item_id, json!({}), &query).await?;
                ctx.output(json!({"command": "drive.move", "mode": "moved", "itemId": item_id, "name": name, "toFolder": to}), || println!("Moved {name:?} to folder {to}"));
            }
        }
        Command::Upload { local_path, parent } => upload(ctx, &drive, &local_path, &parent).await?,
        Command::Download { file_id, output } => {
            download(ctx, &drive, &file_id, output.as_deref()).await?
        }
        _ => unreachable!(),
    }
    Ok(())
}

fn file_md5(path: &Path) -> Result<String> {
    let mut file = fs::File::open(path)?;
    let mut digest = md5::Context::new();
    let mut buffer = vec![0; 256 * 1024];
    loop {
        let length = file.read(&mut buffer)?;
        if length == 0 {
            break;
        }
        digest.consume(&buffer[..length]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

async fn upload(ctx: &Context, drive: &Drive, path: &Path, parent: &str) -> Result<()> {
    let path = fs::canonicalize(path).context("Opening upload file")?;
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .context("Missing upload file name")?;
    let metadata = fs::metadata(&path)?;
    ensure!(metadata.is_file(), "Upload source is not a file");
    let size = metadata.len();
    let md5 = file_md5(&path)?;
    let filter = format!(
        "{} in parents and name = {} and trashed = false",
        quote(parent),
        quote(name)
    );
    let found = drive.query(&filter, "modifiedTime desc").await?;
    if let Some(item) = found
        .iter()
        .find(|item| item["md5Checksum"].as_str() == Some(&md5))
    {
        let id = string(item, "id")?;
        ctx.output(json!({"command":"drive.upload", "skipped":true, "fileId":id, "fileName":name, "totalBytes":size}),
            || println!("An identical file already exists (ID: {id})"));
        return Ok(());
    }
    let meta = json!({"name": name, "parents": [parent]});
    let id = if size <= SIMPLE_LIMIT {
        let boundary = format!("colab-{}", Uuid::new_v4());
        let data = fs::read(&path)?;
        ensure!(
            format!("{:x}", md5::compute(&data)) == md5,
            "File changed before upload"
        );
        let mut body = format!("--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{meta}\r\n--{boundary}\r\nContent-Type: application/octet-stream\r\n\r\n").into_bytes();
        body.extend_from_slice(&data);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        let result = response(
            drive
                .request(Method::POST, "upload/drive/v3/files")?
                .query(&[("uploadType", "multipart"), ("fields", "id")])
                .header(
                    header::CONTENT_TYPE,
                    format!("multipart/related; boundary={boundary}"),
                )
                .body(body),
        )
        .await?;
        string(&result, "id")?.to_owned()
    } else {
        resumable_upload(ctx, drive, &path, meta, size, &md5).await?
    };
    ctx.output(
        json!({"command":"drive.upload", "fileId":id, "fileName":name, "totalBytes":size}),
        || println!("Uploaded {name} ({}) → {id}", runtime::bytes(size)),
    );
    Ok(())
}

#[derive(Deserialize, Serialize)]
struct UploadSession {
    fingerprint: String,
    url: String,
}

enum UploadPosition {
    Continue(u64),
    Complete(String),
    Expired,
}

async fn upload_position(response: Response, total: u64) -> Result<UploadPosition> {
    match response.status().as_u16() {
        200 | 201 => Ok(UploadPosition::Complete(
            string(&response.json().await?, "id")?.to_owned(),
        )),
        308 => {
            let offset = if let Some(range) = response.headers().get(header::RANGE) {
                let value = range
                    .to_str()?
                    .strip_prefix("bytes=0-")
                    .context("Invalid Drive upload range")?;
                value
                    .parse::<u64>()?
                    .checked_add(1)
                    .context("Invalid Drive upload offset")?
            } else {
                0
            };
            ensure!(offset < total, "Drive upload offset exceeds file size");
            Ok(UploadPosition::Continue(offset))
        }
        404 | 410 => Ok(UploadPosition::Expired),
        _ => {
            let status = response.status();
            response.error_for_status()?;
            bail!("Unexpected Drive upload response: HTTP {status}");
        }
    }
}

fn upload_session_request(drive: &Drive, session: &str) -> Result<RequestBuilder> {
    let url = Url::parse(session)?;
    ensure!(
        url.origin() == drive.base.origin(),
        "Drive returned an upload URL on an unexpected origin"
    );
    Ok(drive.http.put(url).bearer_auth(&drive.token))
}

async fn query_upload(drive: &Drive, session: &str, size: u64) -> Result<UploadPosition> {
    upload_position(
        upload_session_request(drive, session)?
            .header(header::CONTENT_LENGTH, 0)
            .header(header::CONTENT_RANGE, format!("bytes */{size}"))
            .send()
            .await?,
        size,
    )
    .await
}

async fn resumable_upload(
    ctx: &Context,
    drive: &Drive,
    path: &Path,
    meta: Value,
    size: u64,
    md5: &str,
) -> Result<String> {
    let dir = ctx.root.join("drive-uploads-rust");
    fs::create_dir_all(&dir)?;
    let mut file = fs::File::open(path)?;
    let hash = format!("{:x}", Sha256::digest(path.to_string_lossy().as_bytes()));
    let key = dir.join(format!("{hash}.json"));
    let guard = lock_file(&key.with_extension("lock"))?;
    guard.lock()?;
    let fingerprint = format!(
        "{:x}",
        Sha256::digest(json!([size, md5, meta, drive.email, drive.base.as_str()]).to_string())
    );
    let mut saved =
        read_json::<UploadSession>(&key).filter(|state| state.fingerprint == fingerprint);
    let mut failures = 0;
    loop {
        let session = match saved.take() {
            Some(session) => session,
            None => {
                let result = drive
                    .request(Method::POST, "upload/drive/v3/files")?
                    .query(&[("uploadType", "resumable"), ("fields", "id")])
                    .header("X-Upload-Content-Type", "application/octet-stream")
                    .header("X-Upload-Content-Length", size)
                    .json(&meta)
                    .send()
                    .await?
                    .error_for_status()?;
                let location = result
                    .headers()
                    .get(header::LOCATION)
                    .context("Drive omitted upload session URL")?
                    .to_str()?;
                let url = drive.base.join(location)?.to_string();
                let _ = upload_session_request(drive, &url)?;
                let state = UploadSession {
                    fingerprint: fingerprint.clone(),
                    url,
                };
                write_json(&key, &state)?;
                state
            }
        };
        let mut position = match query_upload(drive, &session.url, size).await {
            Ok(position) => position,
            Err(error) if transient(&error) && failures < 5 => {
                retry_delay(&mut failures).await;
                saved = Some(session);
                continue;
            }
            Err(error) => return Err(error),
        };
        loop {
            match position {
                UploadPosition::Complete(id) => {
                    let _ = fs::remove_file(&key);
                    return Ok(id);
                }
                UploadPosition::Expired => {
                    ensure!(failures < 5, "Drive upload session repeatedly expired");
                    retry_delay(&mut failures).await;
                    break;
                }
                UploadPosition::Continue(offset) => {
                    ensure!(
                        file.metadata()?.len() == size,
                        "File size changed during upload"
                    );
                    file.seek(SeekFrom::Start(offset))?;
                    let mut data = vec![0; (size - offset).min(CHUNK) as usize];
                    file.read_exact(&mut data)?;
                    let end = offset + data.len() as u64 - 1;
                    let result = async {
                        let response = upload_session_request(drive, &session.url)?
                            .header(header::CONTENT_TYPE, "application/octet-stream")
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes {offset}-{end}/{size}"),
                            )
                            .body(data)
                            .send()
                            .await?;
                        upload_position(response, size).await
                    }
                    .await;
                    match result {
                        Ok(UploadPosition::Continue(next)) if next <= offset => {
                            ensure!(failures < 5, "Drive upload stopped making progress");
                            retry_delay(&mut failures).await;
                            saved = Some(session);
                            break;
                        }
                        Ok(UploadPosition::Expired) => position = UploadPosition::Expired,
                        Ok(next) => {
                            failures = 0;
                            position = next;
                        }
                        Err(error) if transient(&error) && failures < 5 => {
                            retry_delay(&mut failures).await;
                            saved = Some(session);
                            break;
                        }
                        Err(error) => return Err(error),
                    }
                }
            }
        }
    }
}

async fn retry_delay(attempt: &mut u32) {
    sleep(Duration::from_secs(1 << *attempt)).await;
    *attempt += 1;
}

async fn download(ctx: &Context, drive: &Drive, id: &str, output: Option<&Path>) -> Result<()> {
    let metadata = drive.metadata(id).await?;
    ensure!(
        !display(&metadata["mimeType"]).starts_with("application/vnd.google-apps."),
        "Only binary Drive files can be downloaded using this command"
    );
    let name = string(&metadata, "name")?;
    let output = match output {
        Some(output) => output,
        None => {
            let path = Path::new(name);
            let mut components = path.components();
            ensure!(
                matches!(components.next(), Some(Component::Normal(_)))
                    && components.next().is_none()
                    && !name.contains(['/', '\\', ':']),
                "Drive file name cannot be used as a local path. Supply --output."
            );
            path
        }
    };
    let output = std::path::absolute(output)?;
    let parent = output.parent().context("Missing download directory")?;
    fs::create_dir_all(parent)?;
    let total = metadata["size"]
        .as_u64()
        .context("Drive file size is unavailable")?;
    let md5 = metadata["md5Checksum"].as_str();
    let fingerprint = format!(
        "{:x}",
        Sha256::digest(json!([id, total, md5, metadata["modifiedTime"]]).to_string())
    );
    let name_on_disk = output
        .file_name()
        .and_then(|name| name.to_str())
        .context("Missing output file name")?;
    let part = parent.join(format!("{name_on_disk}.{}.part", &fingerprint[..16]));
    let guard = lock_file(&part.with_extension("lock"))?;
    guard.lock()?;
    let mut options = fs::OpenOptions::new();
    options.create(true).read(true).write(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&part)?;
    let mut offset = file.metadata()?.len();
    if offset > total {
        file.set_len(0)?;
        offset = 0;
    }
    let resumed_from = offset;
    let mut failures = 0;
    while offset < total {
        let result = fetch_range(drive, id, &mut file, offset, total).await;
        let next = file.metadata()?.len();
        match result {
            Ok(()) if next == total => break,
            Ok(()) => ensure!(next > offset, "Drive download stopped making progress"),
            Err(error)
                if !transient(&error)
                    && !error.is::<tokio::time::error::Elapsed>()
                    && !error
                        .downcast_ref::<io::Error>()
                        .is_some_and(|error| error.kind() == io::ErrorKind::UnexpectedEof) =>
            {
                return Err(error);
            }
            Err(error) if failures >= 5 => return Err(error),
            Err(_) => retry_delay(&mut failures).await,
        }
        if next > offset {
            failures = 0;
        }
        offset = next;
    }
    ensure!(
        file.metadata()?.len() == total,
        "Drive download size mismatch"
    );
    file.sync_all()?;
    drop(file);
    if let Some(expected) = md5 {
        if file_md5(&part)? != expected {
            let _ = fs::remove_file(&part);
            bail!("Drive download checksum mismatch");
        }
    }
    fs::rename(&part, &output)?;
    ctx.output(json!({"command":"drive.download", "name":name, "localPath":output, "totalBytes":total, "resumedFrom":resumed_from, "md5Verified":md5.is_some()}),
        || println!("Downloaded {name} → {} ({})", output.display(), runtime::bytes(total)));
    Ok(())
}

async fn fetch_range(
    drive: &Drive,
    id: &str,
    file: &mut fs::File,
    offset: u64,
    total: u64,
) -> Result<()> {
    let mut request = drive
        .file(Method::GET, id)?
        .query(&[("alt", "media"), ("supportsAllDrives", "true")])
        .timeout(Duration::from_secs(86_400));
    if offset > 0 {
        request = request.header(header::RANGE, format!("bytes={offset}-"));
    }
    let mut response = request.send().await?.error_for_status()?;
    let mut position = match response.status() {
        StatusCode::PARTIAL_CONTENT => {
            let value = response
                .headers()
                .get(header::CONTENT_RANGE)
                .context("Missing Drive content range")?
                .to_str()?;
            validate_range(value, offset, total)?;
            offset
        }
        StatusCode::OK => {
            file.set_len(0)?;
            0
        }
        status => bail!("Unexpected Drive download response: HTTP {status}"),
    };
    file.seek(SeekFrom::Start(position))?;
    while let Some(data) = timeout(Duration::from_secs(60), response.chunk()).await?? {
        position += data.len() as u64;
        ensure!(
            position <= total,
            "Drive sent more than the expected file size"
        );
        file.write_all(&data)?;
    }
    if position != total {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "Drive download ended before the expected file size",
        )
        .into());
    }
    Ok(())
}

fn validate_range(value: &str, offset: u64, total: u64) -> Result<()> {
    let (range, length) = value
        .strip_prefix("bytes ")
        .and_then(|range| range.split_once('/'))
        .context("Invalid Drive content range")?;
    let (first, last) = range
        .split_once('-')
        .context("Invalid Drive content range")?;
    ensure!(
        first.parse::<u64>()? == offset
            && length.parse::<u64>()? == total
            && last.parse::<u64>()? == total - 1,
        "Drive changed the requested download range"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_drive_metadata_and_quotes_search() {
        assert_eq!(quote("a'b\\c"), r"'a\'b\\c'");
        let data = map_file(
            json!({"id":"file", "size":"123", "owners":[{"emailAddress":"me@example.com"}]}),
        )
        .unwrap();
        assert_eq!(
            data,
            json!({"id":"file", "size":123, "ownerEmail":"me@example.com"})
        );
    }

    #[test]
    fn matches_resume_range_to_revision_length() {
        assert!(validate_range("bytes 3-5/6", 3, 6).is_ok());
        assert!(validate_range("bytes 3-6/7", 3, 6).is_err());
        assert!(validate_range("bytes 0-5/6", 3, 6).is_err());
    }
}
