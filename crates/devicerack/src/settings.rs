//! DR settings.json retains the legacy defaults for listen::resolve_listen.
//! telnet_port round-trips for compatibility. Neither DR host starts Telnet.
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub ws_host: String,
    pub ws_port: u16,
    pub telnet_port: u16,
    pub enable_scripting: bool,
    pub script_log_to_disk: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instance_id: Option<String>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            ws_host: "0.0.0.0".into(),
            ws_port: 18700,
            telnet_port: 18701,
            enable_scripting: false,
            script_log_to_disk: false,
            instance_id: None,
        }
    }
}

fn path() -> Option<std::path::PathBuf> {
    Some(device_service::config::config_dir()?.join("settings.json"))
}

pub fn load() -> Settings {
    path()
        .and_then(|p| std::fs::read(p).ok())
        .and_then(|data| serde_json::from_slice(&data).ok())
        .unwrap_or_default()
}

pub fn save(settings: &Settings) -> Result<(), String> {
    let path = path().ok_or("无法定位配置目录")?;
    let tmp = path.with_extension("json.tmp");
    std::fs::write(
        &tmp,
        serde_json::to_vec_pretty(settings).map_err(|e| e.to_string())?,
    )
    .map_err(|e| format!("写入 {tmp:?} 失败: {e}"))?;
    std::fs::rename(&tmp, &path).map_err(|e| format!("落盘 {path:?} 失败: {e}"))
}

pub fn instance_id() -> String {
    let mut settings = load();
    if let Some(id) = settings.instance_id.as_ref().filter(|id| !id.is_empty()) {
        return id.clone();
    }
    let id = uuid::Uuid::new_v4().to_string();
    settings.instance_id = Some(id.clone());
    if let Err(e) = save(&settings) {
        tracing::warn!("实例 id 落盘失败(跨重启身份将不稳定): {e}");
    }
    id
}

pub fn log_file(port: &str, name: Option<&str>) -> Option<std::path::PathBuf> {
    if load().script_log_to_disk {
        device_service::log_path::run_log_path(port, name)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_settings_roundtrip_and_log_switch() {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let storage = device_service::config::Storage::open(&path).unwrap();
        storage.with(|| {
            let file = path.join("settings.json");
            let legacy = serde_json::json!({
                "instance_id":"rack-old","ws_host":"127.0.0.1","ws_port":18811,
                "telnet_port":0,"enable_scripting":true,"script_log_to_disk":false
            });
            std::fs::write(&file, legacy.to_string()).unwrap();
            assert_eq!(instance_id(), "rack-old");
            assert!(log_file("COM1", None).is_none());
            let mut settings = load();
            save(&settings).unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&std::fs::read(&file).unwrap())
                    .unwrap(),
                legacy
            );
            settings.script_log_to_disk = true;
            save(&settings).unwrap();
            assert!(log_file("COM1", None)
                .unwrap()
                .starts_with(path.join("script-logs")));
        });
        std::fs::remove_dir_all(path).unwrap();
    }
}
