use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::ipc::{CursorState, PollStart};

#[derive(Deserialize)]
struct LegacyState {
    sessions: Option<BTreeMap<String, i64>>,
    timestamp: Option<i64>,
}

#[derive(Serialize, Deserialize)]
struct InitialCheckpoint {
    account: String,
    initial: PollStart,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum LiveCheckpoint {
    Active(CursorState),
    Initial(InitialCheckpoint),
}

pub struct Checkpoint {
    path: PathBuf,
    account: String,
    _lock: File,
}

impl Checkpoint {
    pub fn open(name: &str) -> Result<Self> {
        let cfg = crate::config::load_config()?;
        let account = crate::daemon::incremental::account_id(&cfg.db_dir)?;
        let directory = crate::config::cli_dir().join("state").join(&account);
        Self::at(&directory, &account, name)
    }

    fn at(directory: &Path, account: &str, name: &str) -> Result<Self> {
        fs::create_dir_all(directory)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(directory.join(format!("{name}.lock")))?;
        lock.try_lock()
            .context("该账号已有进程正在使用同一增量游标")?;
        Ok(Self {
            path: directory.join(format!("{name}.json")),
            account: account.to_owned(),
            _lock: lock,
        })
    }

    pub fn load(&self) -> Result<Option<CursorState>> {
        let Some(data) = read_if_exists(&self.path)? else {
            return Ok(None);
        };
        let state: CursorState = serde_json::from_slice(&data)
            .with_context(|| format!("增量状态损坏：{}", self.path.display()))?;
        self.check_account(&state)?;
        Ok(Some(state))
    }

    pub fn begin(&self, start: impl FnOnce() -> Result<PollStart>) -> Result<PollStart> {
        if let Some(data) = read_if_exists(&self.path)? {
            let saved: LiveCheckpoint = serde_json::from_slice(&data)
                .with_context(|| format!("增量状态损坏：{}", self.path.display()))?;
            return match saved {
                LiveCheckpoint::Active(state) => {
                    self.check_account(&state)?;
                    Ok(PollStart::Resume(state))
                }
                LiveCheckpoint::Initial(seed) if seed.account == self.account => {
                    match seed.initial {
                        PollStart::FromNow { started_at } => Ok(PollStart::FromTime {
                            since: started_at,
                            per_chat: BTreeMap::new(),
                        }),
                        other => Ok(other),
                    }
                }
                LiveCheckpoint::Initial(_) => bail!("增量状态账号与当前配置不一致"),
            };
        }
        let initial = start()?;
        save_json(
            &self.path,
            &InitialCheckpoint {
                account: self.account.clone(),
                initial: initial.clone(),
            },
        )?;
        Ok(initial)
    }

    pub fn legacy(&self, name: &str) -> Result<Option<BTreeMap<String, i64>>> {
        legacy(&crate::config::cli_dir().join(name), &self.account)
    }

    fn check_account(&self, state: &CursorState) -> Result<()> {
        if state.account != self.account {
            bail!("daemon 的账号与当前配置不一致，请重启 daemon");
        }
        Ok(())
    }

    pub fn write_and_commit(
        &self,
        output: &mut impl Write,
        state: &CursorState,
        render: impl FnOnce(&mut dyn Write) -> Result<()>,
    ) -> Result<()> {
        self.check_account(state)?;
        render(output)?;
        output.flush()?;
        save_json(&self.path, state)
    }

    pub fn clear(&self) -> Result<()> {
        match fs::remove_file(&self.path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

fn save_json(path: &Path, state: &impl Serialize) -> Result<()> {
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let temp = path.with_extension(format!("{}.{}.tmp", std::process::id(), nonce));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temp)?;
    let saved = (|| -> Result<()> {
        serde_json::to_writer(&mut file, state)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp, path)?;
        Ok(())
    })();
    if saved.is_err() {
        let _ = fs::remove_file(&temp);
    }
    saved.with_context(|| format!("无法提交增量状态：{}", path.display()))
}

fn read_if_exists(path: &Path) -> Result<Option<Vec<u8>>> {
    match fs::read(path) {
        Ok(data) => Ok(Some(data)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn legacy(path: &Path, account: &str) -> Result<Option<BTreeMap<String, i64>>> {
    let Some(data) = read_if_exists(path)? else {
        return Ok(None);
    };
    let state: LegacyState = serde_json::from_slice(&data)
        .with_context(|| format!("旧增量状态损坏：{}", path.display()))?;
    let sessions = match (state.sessions, state.timestamp) {
        (Some(sessions), _) => sessions,
        (None, Some(_)) => return Ok(None), // wx already ignored the old global cursor.
        (None, None) => bail!("旧增量状态格式未知：{}", path.display()),
    };
    // Legacy paths were shared by every account. Adopt each file once, and
    // serialize concurrent attempts to migrate it from different accounts.
    let marker = path.with_extension("account.json");
    let gate = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.with_extension("migration.lock"))?;
    gate.try_lock()
        .context("另一个进程正在迁移旧增量状态，请重试")?;
    if let Some(owner) = read_if_exists(&marker)? {
        let owner: String = serde_json::from_slice(&owner).context("旧增量状态的账号标记损坏")?;
        if owner != account {
            return Ok(None);
        }
    } else {
        save_json(&marker, &account)?;
    }
    Ok(Some(sessions))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    fn state(since: i64) -> CursorState {
        CursorState {
            version: 2,
            account: "test".into(),
            since,
            per_chat: BTreeMap::new(),
            reported_timestamps: BTreeMap::new(),
            range: None,
            backfill_username: None,
            sources: BTreeMap::new(),
        }
    }

    #[test]
    fn failed_stdout_leaves_previous_checkpoint() {
        let path = std::env::temp_dir().join(format!(
            "wx-checkpoint-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let initial = Checkpoint::at(&path, "test", "pending-watch").unwrap();
        assert!(matches!(
            initial
                .begin(|| Ok(PollStart::FromNow { started_at: 123 }))
                .unwrap(),
            PollStart::FromNow { started_at: 123 }
        ));
        drop(initial);
        let restarted = Checkpoint::at(&path, "test", "pending-watch").unwrap();
        assert!(matches!(
            restarted
                .begin(|| panic!("must reuse saved start"))
                .unwrap(),
            PollStart::FromTime { since: 123, .. }
        ));
        drop(restarted);

        let checkpoint = Checkpoint::at(&path, "test", "watch").unwrap();
        checkpoint
            .write_and_commit(&mut Vec::new(), &state(100), |_| Ok(()))
            .unwrap();
        assert!(Checkpoint::at(&path, "test", "watch").is_err());
        let failed = checkpoint.write_and_commit(&mut Vec::new(), &state(200), |_| {
            Err(io::Error::new(io::ErrorKind::BrokenPipe, "fixture").into())
        });
        assert!(failed.is_err());
        assert_eq!(checkpoint.load().unwrap().unwrap().since, 100);
        checkpoint
            .write_and_commit(&mut Vec::new(), &state(200), |_| Ok(()))
            .unwrap();
        assert_eq!(checkpoint.load().unwrap().unwrap().since, 200);
        drop(checkpoint);
        fs::remove_dir_all(path).unwrap();
    }
}
