//! DR 设备表与 SSH 投影或旧拓扑的成组保存。调用者持有 LOCK。
//! 日志删除是提交点。进程中断后先恢复旧文件，再构建运行中的注册表。
use serde::{Deserialize, Serialize};
use std::{
    fs,
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    sync::Mutex,
};

pub(crate) static LOCK: Mutex<()> = Mutex::new(());
const JOURNAL: &str = ".rack-rollback.json";

#[derive(Serialize, Deserialize, Clone, Copy)]
pub(crate) enum Partner {
    Ssh,
    Topology,
}

impl Partner {
    fn path(self, dir: &Path) -> PathBuf {
        dir.join(match self {
            Self::Ssh => "ssh_hosts.json",
            Self::Topology => "topologies.json",
        })
    }
}

#[derive(Serialize, Deserialize)]
struct Backup {
    partner: Partner,
    devices: Option<String>,
    other: Option<String>,
}

pub(crate) fn read(path: &Path) -> Result<Option<String>, String> {
    match fs::read_to_string(path) {
        Ok(s) => Ok(Some(s)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("读取 {} 失败: {e}", path.display())),
    }
}

pub(crate) fn replace(path: &Path, data: &[u8]) -> Result<(), String> {
    let tmp = path.with_file_name(format!(".rack-{}.tmp", uuid::Uuid::new_v4()));
    let mut opts = fs::OpenOptions::new();
    opts.create_new(true).write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    let result = (|| {
        let mut f = opts.open(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
        drop(f);
        fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(tmp);
    }
    result.map_err(|e| format!("写入 {} 失败: {e}", path.display()))
}

fn restore(path: &Path, old: Option<String>) -> Result<(), String> {
    if read(path)? == old {
        return Ok(());
    }
    match old {
        Some(s) => replace(path, s.as_bytes()),
        None => fs::remove_file(path).map_err(|e| e.to_string()),
    }
}

pub(crate) fn recover(dir: &Path) -> Result<(), String> {
    let journal = dir.join(JOURNAL);
    let Some(raw) = read(&journal)? else {
        return Ok(());
    };
    let backup: Backup =
        serde_json::from_str(&raw).map_err(|_| "设备恢复日志损坏，请从快照恢复")?;
    restore(&dir.join("devices.json"), backup.devices)?;
    restore(&backup.partner.path(dir), backup.other)?;
    fs::remove_file(journal).map_err(|e| e.to_string())
}

#[cfg(test)]
thread_local! {
pub(crate) static CRASH_SECOND: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
pub(crate) static FAIL_SECOND: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }

pub(crate) fn commit(
    dir: &Path,
    devices: &[crate::device::Device],
    partner: Partner,
    other: &impl Serialize,
) -> Result<(), String> {
    let path = dir.join("devices.json");
    let second = partner.path(dir);
    let journal = dir.join(JOURNAL);
    let old = Backup {
        partner,
        devices: read(&path)?,
        other: read(&second)?,
    };
    let first = serde_json::to_vec_pretty(devices).map_err(|e| e.to_string())?;
    let next = serde_json::to_vec_pretty(other).map_err(|e| e.to_string())?;
    replace(
        &journal,
        &serde_json::to_vec(&old).map_err(|e| e.to_string())?,
    )?;
    let result = (|| {
        replace(&path, &first)?;
        #[cfg(test)]
        if CRASH_SECOND.with(|f| f.get()) {
            std::process::exit(73);
        }
        #[cfg(test)]
        if FAIL_SECOND.with(|f| f.replace(false)) {
            return Err("模拟第二份文件写入失败".to_string());
        }
        replace(&second, &next)?;
        fs::remove_file(&journal).map_err(|e| e.to_string())
    })();
    if let Err(e) = result {
        recover(dir)
            .map_err(|rollback| format!("{e}；恢复失败，请停止服务并检查快照: {rollback}"))?;
        return Err(e);
    }
    Ok(())
}

pub(crate) fn open() -> Result<PathBuf, String> {
    let dir = device_service::config::config_dir().ok_or("无法定位配置目录")?;
    recover(&dir)?;
    Ok(dir)
}

pub(crate) fn for_state(state: &device_runtime::DeviceRuntime) -> Result<PathBuf, String> {
    if let Some(storage) = &state.storage {
        recover(storage.root())?;
        Ok(storage.root().to_owned())
    } else {
        open()
    }
}

pub(crate) fn hosts(dir: &Path) -> Result<Vec<device_runtime::ssh::SshHostRecord>, String> {
    let raw = read(&Partner::Ssh.path(dir))?;
    serde_json::from_str(raw.as_deref().unwrap_or("[]"))
        .map_err(|_| "SSH 注册表损坏，拒绝覆盖".into())
}
