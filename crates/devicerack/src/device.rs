//! 被测设备注册表（devices.json）：设备 = 身份（一台被调试的机器），
//! 通道 = 接入方式，**通道携带完整接入配置**（P2.6"通道归设备"）——
//! 串口通道内联打开参数（波特率/校验/…），SSH 通道内联主机+认证（admin@ 与
//! support@ 是一台设备的两条通道）。
//!
//! SSH 凭据库（ssh_hosts.json）降级为连接层实现细节：设备保存时把 SSH 通道投影进
//! 凭据库（id 稳定 → 端口键 `sshUuid::shell` 跨编辑不变），用户不再直接管理。
//!
//! 校验闸门：设备名唯一；串口端口跨设备不共用；SSH id 与 host:port 跨设备
//! 不重复；SSH 字段完整性。占用粒度即设备级（见 lease.rs）。

use crate::assets::{self, LOCK};
use serde::{Deserialize, Serialize};
use ss_core::SerialConfig;
use device_runtime::DeviceRuntime;
use std::path::{Path, PathBuf};

/// SSH 通道的完整配置（内联）。id 稳定（= 凭据库键/端口键首段）：编辑保留、
/// 新建生成——端口寻址与会话池跨编辑不漂移。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SshChannelConfig {
    #[serde(default = "gen_uuid")]
    pub id: String,
    pub host: String,
    #[serde(default = "default_ssh_port")]
    pub port: u16,
    pub username: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nickname: Option<String>,
    pub auth: device_runtime::ssh::SshAuthRecord,
    /// 允许旧版 MAC（hmac-sha1）——只支持旧算法的老交换机才开（同
    /// serial-studio 的按主机开关，投影透传给凭据库/会话建立）。
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_legacy_mac: bool,
}

fn default_ssh_port() -> u16 {
    22
}
fn gen_uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

impl SshChannelConfig {
    /// 测试夹具：按 id 造一条 Agent 认证的通道（lease/topology 测试用）。
    #[cfg(test)]
    pub fn ssh_fixture(id: &str) -> Self {
        Self {
            id: id.into(),
            host: "192.0.2.70".into(),
            port: 22,
            username: "root".into(),
            nickname: None,
            auth: device_runtime::ssh::SshAuthRecord::Agent,
            allow_legacy_mac: false,
        }
    }

    /// 展示名：昵称回退 user@host。
    pub fn label(&self) -> String {
        self.nickname
            .as_deref()
            .filter(|n| !n.trim().is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("{}@{}", self.username, self.host))
    }

    /// 投影为凭据库条目（端点固定默认 shell——v1 不做端点管理）。
    /// allow_legacy_mac 透传（老交换机兼容开关，与 serial-studio 同语义）。
    pub fn to_host_record(&self) -> device_runtime::ssh::SshHostRecord {
        device_runtime::ssh::SshHostRecord {
            mac: None,
            sudo: None,
            allow_legacy_mac: self.allow_legacy_mac,
            id: self.id.clone(),
            host: self.host.trim().into(),
            port: self.port,
            username: self.username.trim().into(),
            nickname: self.nickname.clone().filter(|n| !n.trim().is_empty()),
            auth: self.auth.clone(),
            endpoints: vec![device_runtime::ssh::SshEndpointRecord {
                name: "shell".into(),
                r#type: "shell".into(),
                alias: None,
            }],
        }
    }
}

/// 接入通道。serial 的 port 为本机裸名或级联端口键（设备插在另一台 ss 主机），
/// config 内联打开参数；ssh 内联完整登录配置。
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Channel {
    Serial {
        port: String,
        #[serde(default)]
        config: SerialConfig,
    },
    Ssh(SshChannelConfig),
}

impl Channel {
    pub fn label(&self) -> String {
        match self {
            Channel::Serial { port, config } => format!("串口 {port}·{}bps", config.baud_rate),
            Channel::Ssh(s) => format!("SSH {}", s.label()),
        }
    }

    /// 通道是否覆盖写入端口键 w：serial 精确比对端口键；ssh 比对复合键首段
    /// （id 的任意端点与实例行都算该通道）。
    pub fn covers(&self, w: &str) -> bool {
        match self {
            Channel::Serial { port, .. } => port == w,
            Channel::Ssh(s) => ss_core::split_port_key(w).0 == s.id,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Device {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub location: String,
    #[serde(default)]
    pub channels: Vec<Channel>,
}

/// 创建/更新请求体（channels 即定型形态；校验在此层）。
#[derive(Debug, Clone, Deserialize, Default)]
pub struct DeviceInput {
    pub name: String,
    #[serde(default)]
    pub model: String,
    #[serde(default)]
    pub location: String,
    #[serde(default)]
    pub channels: Vec<Channel>,
}

// ===== 存储（照 topology store 模式）=====

fn file_at(dir: &Path) -> PathBuf {
    dir.join("devices.json")
}

pub fn load() -> Vec<Device> {
    let _g = LOCK.lock().unwrap();
    assets::open()
        .and_then(|dir| load_locked(&dir))
        .unwrap_or_else(|e| {
            tracing::error!("设备加载失败: {e}");
            Vec::new()
        })
}

pub(crate) fn load_locked(dir: &Path) -> Result<Vec<Device>, String> {
    let (devices, changed) = read_devices(dir)?;
    if changed {
        assets::replace(
            &file_at(dir),
            &serde_json::to_vec_pretty(&devices).map_err(|e| e.to_string())?,
        )?;
    }
    Ok(devices)
}

/// 旧拓扑与旧设备同时存在时，先只在内存中展开引用，合并后统一提交。
pub(crate) fn read_devices(dir: &Path) -> Result<(Vec<Device>, bool), String> {
    let Some(raw) = assets::read(&file_at(dir))? else {
        return Ok((Vec::new(), false));
    };
    if let Ok(list) = serde_json::from_str::<Vec<Device>>(&raw) {
        return Ok((list, false));
    }
    let mut rows: Vec<serde_json::Value> =
        serde_json::from_str(&raw).map_err(|_| "设备表损坏，拒绝覆盖")?;
    let hosts = assets::hosts(dir)?;
    for row in &mut rows {
        let Some(channels) = row
            .get_mut("channels")
            .and_then(serde_json::Value::as_array_mut)
        else {
            continue;
        };
        channels.retain_mut(|channel| {
            if channel["type"] != "ssh" {
                return true;
            }
            let Some(id) = channel["ref"].as_str() else {
                return true;
            };
            let Some(rec) = hosts.iter().find(|h| h.id == id) else {
                tracing::warn!("旧设备中有悬空 SSH 引用，已跳过该通道");
                return false;
            };
            *channel = serde_json::json!(Channel::Ssh(SshChannelConfig {
                id: rec.id.clone(),
                host: rec.host.clone(),
                port: rec.port,
                username: rec.username.clone(),
                nickname: rec.nickname.clone(),
                auth: rec.auth.clone(),
                allow_legacy_mac: rec.allow_legacy_mac,
            }));
            true
        });
    }
    let list = serde_json::from_value(serde_json::Value::Array(rows))
        .map_err(|_| "设备表损坏，拒绝覆盖")?;
    Ok((list, true))
}

/// 校验（create/update 共用闸门）：名称非空且同表唯一（update 排除自身）；
/// 串口端口跨设备不共用；SSH id 与 host:port 跨设备不重复；SSH 字段完整。
/// 收集全部错误一次报告。
fn validate(input: &DeviceInput, self_id: Option<&str>, existing: &[Device]) -> Result<(), String> {
    let mut errors = Vec::new();
    let name = input.name.trim();
    if name.is_empty() {
        errors.push("设备名称不能为空白".into());
    } else if existing
        .iter()
        .any(|d| d.name == name && d.id != self_id.unwrap_or(""))
    {
        errors.push(format!("设备名称「{name}」已存在，请换一个"));
    }
    // 其它设备已占的串口端口 / SSH（id 与 host:port）
    let mut used_serial: Vec<&str> = Vec::new();
    let mut used_ssh_id: Vec<&str> = Vec::new();
    let mut used_ssh_addr: Vec<(String, u16)> = Vec::new();
    for d in existing {
        if Some(d.id.as_str()) == self_id {
            continue;
        }
        for ch in &d.channels {
            match ch {
                Channel::Serial { port, .. } => used_serial.push(port),
                Channel::Ssh(s) => {
                    used_ssh_id.push(&s.id);
                    used_ssh_addr.push((s.host.trim().to_string(), s.port));
                }
            }
        }
    }
    for ch in &input.channels {
        match ch {
            Channel::Serial { port, .. } => {
                let p = port.trim();
                if p.is_empty() {
                    errors.push("串口通道的端口不能为空".into());
                }
                if used_serial.iter().any(|u| u.eq_ignore_ascii_case(p)) {
                    errors.push(format!("串口「{p}」已是其它设备的通道"));
                }
                if input
                    .channels
                    .iter()
                    .filter(|c| matches!(c, Channel::Serial { port, .. } if port.eq_ignore_ascii_case(p)))
                    .count()
                    > 1
                {
                    errors.push(format!("串口「{p}」在通道列表中重复"));
                }
            }
            Channel::Ssh(s) => {
                if s.host.trim().is_empty() {
                    errors.push("SSH 通道的主机地址不能为空".into());
                }
                if s.username.trim().is_empty() {
                    errors.push(format!("SSH 通道「{}」的用户名不能为空", s.label()));
                }
                if input
                    .channels
                    .iter()
                    .filter(|c| matches!(c, Channel::Ssh(x) if x.id == s.id))
                    .count()
                    > 1
                {
                    errors.push(format!("SSH 通道「{}」在通道列表中重复", s.label()));
                }
                if used_ssh_id.contains(&s.id.as_str()) {
                    errors.push(format!("SSH 通道「{}」的 id 与其它设备冲突", s.label()));
                }
                let addr = (s.host.trim().to_string(), s.port);
                if used_ssh_addr.contains(&addr) {
                    errors.push(format!(
                        "SSH 通道「{}」与其它设备同地址（{}:{}）",
                        s.label(),
                        addr.0,
                        addr.1
                    ));
                }
                match &s.auth {
                    device_runtime::ssh::SshAuthRecord::Shared { .. }
                    | device_runtime::ssh::SshAuthRecord::Encrypted { .. }
                    | device_runtime::ssh::SshAuthRecord::Credential { .. }
                    | device_runtime::ssh::SshAuthRecord::Config { .. }
                    | device_runtime::ssh::SshAuthRecord::Auto { .. } => {
                        errors.push("仅本机 SSH 设备编辑器可配置此认证方式".into());
                    }
                    device_runtime::ssh::SshAuthRecord::Key { key_path }
                        if key_path.trim().is_empty() =>
                    {
                        errors.push(format!("SSH 通道「{}」的密钥路径不能为空", s.label()));
                    }
                    device_runtime::ssh::SshAuthRecord::Password { password } if password.is_empty() => {
                        errors.push(format!(
                            "SSH 通道「{}」缺少密码（编辑时留空=沿用已存密码由前端补齐后提交）",
                            s.label()
                        ));
                    }
                    _ => {}
                }
            }
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("\n"))
    }
}

/// 仅移除本次编辑前属于设备、编辑后不再使用的 SSH 记录。
fn commit(
    dir: &Path,
    devices: &[Device],
    previous: &[Channel],
    changed_id: &str,
    state: &DeviceRuntime,
) -> Result<(), String> {
    device_runtime::ssh::managed::with_registry_lock(|| {
        let mut entries = assets::hosts(dir)?;
        // 只更新本次编辑涉及的通道，避免覆盖其它设备已迁移的认证引用和端点别名。
        let channels = devices
            .iter()
            .find(|d| d.id == changed_id)
            .map(|d| d.channels.as_slice())
            .unwrap_or_default();
        let owned_before = |id: &str| {
            previous
                .iter()
                .any(|ch| matches!(ch,Channel::Ssh(s) if s.id == id))
        };
        entries.retain(|old| {
            !owned_before(&old.id)
                || channels
                    .iter()
                    .any(|ch| matches!(ch,Channel::Ssh(s) if s.id == old.id))
        });
        for channel in channels {
            let Channel::Ssh(ssh) = channel else { continue };
            let mut next = ssh.to_host_record();
            if let Some(old) = entries.iter_mut().find(|h| h.id == ssh.id) {
                if !owned_before(&ssh.id) {
                    return Err("SSH 通道 id 与既有登记冲突".into());
                }
                if previous.contains(channel) {
                    continue;
                }
                next.endpoints.clone_from(&old.endpoints);
                if old.host == next.host && old.port == next.port && old.username == next.username {
                    next.mac.clone_from(&old.mac);
                    next.sudo.clone_from(&old.sudo);
                }
                *old = next;
            } else {
                entries.push(next);
            }
        }
        assets::commit(dir, devices, assets::Partner::Ssh, &entries)?;
        state.ssh.update_registry(entries);
        Ok(())
    })
}

pub fn create(input: &DeviceInput, state: &DeviceRuntime) -> Result<Device, String> {
    let _g = LOCK.lock().unwrap();
    let dir = assets::for_state(state)?;
    let mut list = load_locked(&dir)?;
    validate(input, None, &list)?;
    let dev = Device {
        id: uuid::Uuid::new_v4().to_string(),
        name: input.name.trim().into(),
        model: input.model.trim().into(),
        location: input.location.trim().into(),
        channels: normalize_channels(input.channels.clone()),
    };
    list.push(dev.clone());
    commit(&dir, &list, &[], &dev.id, state)?;
    Ok(dev)
}

/// 空 SSH 通道 id → 生成稳定 uuid（UI 新建时传 "" 覆盖了 serde default 的场景）。
fn normalize_channels(channels: Vec<Channel>) -> Vec<Channel> {
    channels
        .into_iter()
        .map(|c| match c {
            Channel::Ssh(mut s) if s.id.trim().is_empty() => {
                s.id = gen_uuid();
                Channel::Ssh(s)
            }
            other => other,
        })
        .collect()
}

pub fn update(id: &str, input: &DeviceInput, state: &DeviceRuntime) -> Result<Device, String> {
    let _g = LOCK.lock().unwrap();
    let dir = assets::for_state(state)?;
    let mut list = load_locked(&dir)?;
    validate(input, Some(id), &list)?;
    let dev = list
        .iter_mut()
        .find(|d| d.id == id)
        .ok_or_else(|| format!("设备不存在: {id}"))?;
    dev.name = input.name.trim().into();
    dev.model = input.model.trim().into();
    dev.location = input.location.trim().into();
    let previous = std::mem::replace(
        &mut dev.channels,
        normalize_channels(input.channels.clone()),
    );
    let updated = dev.clone();
    commit(&dir, &list, &previous, id, state)?;
    Ok(updated)
}

/// 删除设备；被拓扑引用时拒绝并列出拓扑名。其 SSH 通道的凭据随之删除。
pub fn delete(id: &str, state: &DeviceRuntime) -> Result<Device, String> {
    let _g = LOCK.lock().unwrap();
    let dir = assets::for_state(state)?;
    let topologies = crate::topology::load_locked(&dir)?;
    let mut list = load_locked(&dir)?;
    let pos = list
        .iter()
        .position(|d| d.id == id)
        .ok_or_else(|| format!("设备不存在: {id}"))?;
    let referrers: Vec<String> = topologies
        .into_iter()
        .filter(|t| t.members.iter().any(|m| m.device == id))
        .map(|t| t.name)
        .collect();
    if !referrers.is_empty() {
        return Err(format!(
            "设备被拓扑引用（{}），先从这些拓扑移除再删除",
            referrers.join("、")
        ));
    }
    let removed = list.remove(pos);
    commit(&dir, &list, &removed.channels, id, state)?;
    Ok(removed)
}

/// 按 id 或名称查找。
pub fn find(id_or_name: &str) -> Option<Device> {
    let key = id_or_name.trim();
    load().into_iter().find(|d| d.id == key || d.name == key)
}

/// 端口键 → 属主设备（占用判定与写闸的映射核心）。遍历注册表比对通道；
/// devices.json 量级小，每次查表读文件可接受（后续可加缓存）。
pub fn device_of_port(port_key: &str) -> Option<Device> {
    load()
        .into_iter()
        .find(|d| d.channels.iter().any(|ch| ch.covers(port_key)))
}

/// 设备在当前已开端口中覆盖的端口键（强释放收口用）。
pub fn open_ports_of_device(dev: &Device, open_ports: &[String]) -> Vec<String> {
    open_ports
        .iter()
        .filter(|p| dev.channels.iter().any(|ch| ch.covers(p)))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{
        ensure_test_config_dir, make_state, reset_stores, unique_name, STORE_LOCK,
    };
    use device_runtime::ssh::SshAuthRecord;

    /// allow_legacy_mac 投影透传（老交换机 hmac-sha1 兼容开关）。
    #[test]
    fn legacy_mac_passthrough_to_host_record() {
        let mut s = SshChannelConfig::ssh_fixture("ssh-lm");
        assert!(!s.to_host_record().allow_legacy_mac, "默认关");
        s.allow_legacy_mac = true;
        assert!(s.to_host_record().allow_legacy_mac, "开则透传到凭据库条目");
    }

    fn serial(port: &str, baud: u32) -> Channel {
        Channel::Serial {
            port: port.into(),
            config: SerialConfig {
                baud_rate: baud,
                ..SerialConfig::default()
            },
        }
    }
    fn ssh(host: &str, user: &str) -> Channel {
        Channel::Ssh(SshChannelConfig {
            id: gen_uuid(),
            host: host.into(),
            port: 22,
            username: user.into(),
            nickname: None,
            auth: SshAuthRecord::Password {
                password: "pw".into(),
            },
            allow_legacy_mac: false,
        })
    }
    fn input(name: &str, channels: Vec<Channel>) -> DeviceInput {
        DeviceInput {
            name: name.into(),
            model: String::new(),
            location: String::new(),
            channels,
        }
    }

    #[test]
    fn covers_by_channel_type() {
        let s = serial("COM4", 115200);
        assert!(s.covers("COM4"));
        assert!(!s.covers("COM5"));
        assert!(
            s.label().contains("115200"),
            "串口标签带波特率: {}",
            s.label()
        );
        let sid = match &ssh("192.0.2.1", "root") {
            Channel::Ssh(s2) => s2.id.clone(),
            _ => unreachable!(),
        };
        let c = Channel::Ssh(SshChannelConfig {
            id: sid.clone(),
            host: "192.0.2.1".into(),
            port: 22,
            username: "root".into(),
            nickname: Some("车间网关".into()),
            auth: SshAuthRecord::Agent,
            allow_legacy_mac: false,
        });
        assert!(c.covers(&format!("{sid}::shell")), "SSH 通道覆盖端点");
        assert!(c.covers(&format!("{sid}::shell@3")), "含实例行");
        assert!(!c.covers("other::shell"));
        assert_eq!(c.label(), "SSH 车间网关", "昵称优先");
    }

    #[tokio::test]
    async fn projection_failure_is_reported() {
        let _g = STORE_LOCK.lock().unwrap();
        ensure_test_config_dir();
        reset_stores();
        let state = make_state();
        let path = device_service::config::config_dir()
            .unwrap()
            .join("ssh_hosts.json");
        let _ = std::fs::remove_file(&path);
        std::fs::create_dir(&path).unwrap();
        let result = create(&input("failure", vec![ssh("192.0.2.7", "root")]), &state);
        std::fs::remove_dir(path).unwrap();
        assert!(result.is_err());
        assert!(load().is_empty());
    }

    #[tokio::test]
    async fn failed_second_write_rolls_back_crud() {
        let _g = STORE_LOCK.lock().unwrap();
        ensure_test_config_dir();
        reset_stores();
        let state = make_state();
        let original = state.ssh.registry_snapshot();
        device_runtime::ssh::store::save(&original).unwrap();
        let a = input("failure", vec![ssh("192.0.2.7", "root")]);
        assets::FAIL_SECOND.with(|f| f.set(true));
        assert!(create(&a, &state).is_err());
        assert!(load().is_empty());
        assert_eq!(state.ssh.registry_snapshot(), original);
        let dev = create(&a, &state).unwrap();
        let snapshot = state.ssh.registry_snapshot();
        let b = input("new", vec![ssh("192.0.2.8", "root")]);
        for deleting in [false, true] {
            assets::FAIL_SECOND.with(|f| f.set(true));
            let result = if deleting {
                delete(&dev.id, &state)
            } else {
                update(&dev.id, &b, &state)
            };
            assert!(result.is_err());
            assert_eq!(load(), vec![dev.clone()]);
            assert_eq!(state.ssh.registry_snapshot(), snapshot);
            assert_eq!(device_runtime::ssh::store::load(), snapshot);
        }
        update(&dev.id, &b, &state).unwrap();
        assert_eq!(state.ssh.registry_snapshot().len(), original.len() + 1);
        delete(&dev.id, &state).unwrap();
        assert_eq!(device_runtime::ssh::store::load(), original);
    }

    #[tokio::test]
    async fn crud_projection_and_exclusivity() {
        let _g = STORE_LOCK.lock().unwrap();
        ensure_test_config_dir();
        reset_stores();
        let state = make_state();
        let n = unique_name("设备");

        let a = create(
            &input(&n, vec![serial("COM4", 9600), ssh("192.0.2.70", "root")]),
            &state,
        )
        .unwrap();
        assert_eq!(a.channels.len(), 2);
        // 串口参数落盘
        assert!(
            matches!(&a.channels[0], Channel::Serial { config, .. } if config.baud_rate == 9600)
        );
        // 投影：凭据库 + SshManager 注册表出现该 SSH 通道
        let ssh_id = match &a.channels[1] {
            Channel::Ssh(s) => s.id.clone(),
            _ => unreachable!(),
        };
        assert!(device_runtime::ssh::store::load().iter().any(|h| h.id == ssh_id));
        assert!(state.ssh.registry_snapshot().iter().any(|h| h.id == ssh_id));

        // 同地址二注册拒绝；串口冲突拒绝；缺密码拒绝
        let err = create(
            &input(&unique_name("设备"), vec![ssh("192.0.2.70", "root")]),
            &state,
        )
        .unwrap_err();
        assert!(err.contains("同地址"), "{err}");
        let err = create(
            &input(&unique_name("设备"), vec![serial("COM4", 9600)]),
            &state,
        )
        .unwrap_err();
        assert!(err.contains("已是其它设备"), "{err}");
        let bad = input(
            &unique_name("设备"),
            vec![Channel::Ssh(SshChannelConfig {
                id: gen_uuid(),
                host: "192.0.2.99".into(),
                port: 22,
                username: "root".into(),
                nickname: None,
                auth: SshAuthRecord::Password {
                    password: String::new(),
                },
                allow_legacy_mac: false,
            })],
        );
        let err = create(&bad, &state).unwrap_err();
        assert!(err.contains("缺少密码"), "{err}");

        // 更新改 host → 投影同步（同 id）
        let mut updated_input = input(&n, vec![serial("COM4", 9600), ssh("192.0.2.71", "root")]);
        if let Channel::Ssh(s) = &mut updated_input.channels[1] {
            s.id = ssh_id.clone();
        }
        let _ = update(&a.id, &updated_input, &state).unwrap();
        let reg = device_runtime::ssh::store::load();
        assert_eq!(
            reg.iter().find(|h| h.id == ssh_id).unwrap().host,
            "192.0.2.71"
        );

        // 端口 → 属主（覆盖判定走内联 id）
        let owner = device_of_port(&format!("{ssh_id}::shell")).unwrap();
        assert_eq!(owner.id, a.id);
        assert!(device_of_port("COM4").is_some());
        assert!(device_of_port("COM99").is_none());

        // 删除 → 凭据随之删除（显式 removed）
        delete(&a.id, &state).unwrap();
        assert!(!device_runtime::ssh::store::load().iter().any(|h| h.id == ssh_id));
        assert!(delete(&a.id, &state).is_err());
    }

    #[tokio::test]
    async fn legacy_ref_channels_migrated_inline() {
        let _g = STORE_LOCK.lock().unwrap();
        ensure_test_config_dir();
        reset_stores();
        // 凭据库里有一条 ssh-x1
        let state = make_state();
        let rec = state
            .ssh
            .registry_snapshot()
            .into_iter()
            .find(|r| r.id == "ssh-x1")
            .unwrap();
        device_runtime::ssh::store::save(&[rec]).unwrap();
        // 旧形态 devices.json：serial 无 config、ssh 用 ref；ref 悬空的那条被弃
        let dir = device_service::config::config_dir().unwrap();
        let legacy = serde_json::json!([{
            "id": "dev-legacy",
            "name": unique_name("旧设备"),
            "channels": [
                { "type": "serial", "port": "COM4" },
                { "type": "ssh", "ref": "ssh-x1" },
                { "type": "ssh", "ref": "ghost" }
            ]
        }]);
        std::fs::write(dir.join("devices.json"), legacy.to_string()).unwrap();

        let list = load();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].channels.len(), 2, "悬空 ref 通道被弃");
        assert!(
            matches!(&list[0].channels[0], Channel::Serial { config, .. } if config.baud_rate == 115200)
        );
        assert!(
            matches!(&list[0].channels[1], Channel::Ssh(s) if s.id == "ssh-x1" && s.host == "192.0.2.70")
        );
        // 重读不再迁移
        assert_eq!(load().len(), 1);
        delete(&list[0].id, &state).unwrap();
    }
}
