use anyhow::{Context as _, Result, bail};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    env, fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
};
use uuid::Uuid;

#[derive(Clone)]
pub struct Context {
    pub root: PathBuf,
    pub profile: Option<String>,
    pub json: bool,
    pub verbose: bool,
}

impl Context {
    pub fn new(json: bool) -> Result<Self> {
        let profile = profile(env::var("COLAB_PROFILE").ok().as_deref())?;
        let root = env::var_os("COLAB_CONFIG_DIR")
            .map(PathBuf::from)
            .or_else(|| dirs::home_dir().map(|home| home.join(".config").join("colab-cli")))
            .context("Cannot locate the Colab configuration directory")?;
        Ok(Self {
            root,
            profile,
            json,
            verbose: false,
        })
    }

    pub fn profile_dir(&self) -> PathBuf {
        self.profile.as_ref().map_or_else(
            || self.root.clone(),
            |name| self.root.join("profiles").join(name),
        )
    }

    pub fn profile_name(&self) -> &str {
        self.profile.as_deref().unwrap_or("default")
    }

    pub fn label(&self) -> String {
        self.profile
            .as_ref()
            .map_or_else(String::new, |name| format!(" (profile: {name})"))
    }

    pub fn login_command(&self) -> String {
        self.profile.as_ref().map_or_else(
            || "colab-rs auth login".into(),
            |name| format!("COLAB_PROFILE={name} colab-rs auth login"),
        )
    }

    pub fn output(&self, value: impl Serialize, human: impl FnOnce()) {
        if self.json {
            println!(
                "{}",
                serde_json::to_string(&value).expect("valid command output")
            );
        } else {
            human();
        }
    }
}

pub fn profile(raw: Option<&str>) -> Result<Option<String>> {
    let Some(raw) = raw else { return Ok(None) };
    let name = raw.to_ascii_lowercase();
    if !valid_name(&name) {
        bail!(
            "Invalid COLAB_PROFILE {raw:?}: use a name or email made of letters, digits and . _ + @ -"
        );
    }
    Ok((name != "default").then_some(name))
}

pub fn valid_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._+@-".contains(&b))
}

pub fn auth_timeout(raw: Option<&str>) -> Result<u64> {
    let Some(raw) = raw else { return Ok(300) };
    if !raw.starts_with('0')
        && raw.bytes().all(|b| b.is_ascii_digit())
        && let Ok(value @ 1..=2_147_483) = raw.parse()
    {
        return Ok(value);
    }
    bail!(
        "Invalid COLAB_AUTH_TIMEOUT_SECONDS {raw:?}: use a whole number of seconds from 1 to 2147483"
    )
}

pub fn read_json<T: DeserializeOwned>(path: &Path) -> Option<T> {
    serde_json::from_slice(&fs::read(path).ok()?).ok()
}

pub fn write_json(path: &Path, value: &impl Serialize) -> Result<()> {
    write_atomic(path, &serde_json::to_vec_pretty(value)?)
}

pub fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path.parent().context("Missing parent directory")?;
    if !parent.as_os_str().is_empty() {
        fs::create_dir_all(parent)?;
    }
    let temp = parent.join(format!(".colab-{}.tmp", Uuid::new_v4()));
    let result = (|| -> io::Result<()> {
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result.with_context(|| format!("Writing {}", path.display()))
}

pub fn detach(command: &mut Command) -> &mut Command {
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        use windows_sys::Win32::{
            Foundation::{HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE, SetHandleInformation},
            System::Console::{
                GetStdHandle, STD_ERROR_HANDLE, STD_INPUT_HANDLE, STD_OUTPUT_HANDLE,
            },
        };
        // Detached workers use their own NUL handles. Inherited copies of the
        // caller's pipes would keep the caller's subprocess collector open.
        for stream in [STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, STD_ERROR_HANDLE] {
            // GetStdHandle returns a borrowed handle owned by this process.
            unsafe {
                let handle = GetStdHandle(stream);
                if !handle.is_null() && handle != INVALID_HANDLE_VALUE {
                    SetHandleInformation(handle, HANDLE_FLAG_INHERIT, 0);
                }
            }
        }
        command.creation_flags(0x0000_0008 | 0x0000_0200);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn profiles_and_timeout() {
        assert_eq!(
            profile(Some("TEAM+X@EXAMPLE.COM")).unwrap().as_deref(),
            Some("team+x@example.com")
        );
        assert_eq!(profile(Some("DEFAULT")).unwrap(), None);
        for name in ["", "../root", ".hidden", "a/b", "a\\b", "名", " a"] {
            assert!(profile(Some(name)).is_err(), "{name}");
        }
        assert_eq!(auth_timeout(None).unwrap(), 300);
        assert_eq!(auth_timeout(Some("2147483")).unwrap(), 2_147_483);
        for timeout in ["0", "01", "-1", "1.5", "2147484", "", " 9"] {
            assert!(auth_timeout(Some(timeout)).is_err(), "{timeout}");
        }
    }
}
