use crate::{
    config::{detach, read_json, write_json},
    execution::lock_file,
};
use anyhow::{Context as _, Result, bail};
use serde::de::DeserializeOwned;
use std::{env, fs, path::Path, process::Command, time::Duration};
use tokio::time::{Instant, sleep};

pub fn next_id(root: &Path, name: &str) -> Result<u64> {
    fs::create_dir_all(root)?;
    let path = root.join(name);
    let lock = lock_file(&path.with_extension("lock"))?;
    lock.lock()?;
    let next = read_json::<u64>(&path)
        .unwrap_or(0)
        .checked_add(1)
        .context("No more IDs available")?;
    write_json(&path, &next)?;
    Ok(next)
}

pub fn running(path: &Path) -> Result<bool> {
    let lock = lock_file(path)?;
    match lock.try_lock() {
        Ok(()) => Ok(false),
        Err(std::fs::TryLockError::WouldBlock) => Ok(true),
        Err(std::fs::TryLockError::Error(error)) => Err(error.into()),
    }
}

pub async fn start<T: DeserializeOwned>(
    args: &[String],
    ready: &Path,
    limit: Duration,
) -> Result<T> {
    let mut child = detach(&mut Command::new(env::current_exe()?))
        .args(args)
        .spawn()?;
    let deadline = Instant::now() + limit;
    loop {
        if let Some(result) = read_json::<T>(ready) {
            return Ok(result);
        }
        if child.try_wait()?.is_some() || Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            bail!("Background worker did not become ready");
        }
        sleep(Duration::from_millis(50)).await;
    }
}
