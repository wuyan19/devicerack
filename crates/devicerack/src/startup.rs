use device_service::config::{Storage, CONFIG_DIR_ENV};
use device_service::listener;
use std::{ffi::OsString, path::PathBuf, sync::Arc};

fn rack_service(storage: &Storage) -> device_service::ServiceState {
    storage.with(|| {
        let id: Arc<str> = crate::settings::instance_id().into();
        let runtime =
            device_runtime::DeviceRuntime::assemble(Some(storage.clone()), id.clone(), None);
        device_service::ServiceState {
            runtime,
            connections: Default::default(),
            access: Arc::new(device_service::access::AccessControl::load()),
            port_groups: Arc::new(device_service::port_groups::PortGroupsStore::from_root(
                Some(storage.root()),
                &id,
            )),
            scripts: device_service::ScriptHost::new(
                crate::settings::load().enable_scripting,
                4,
                crate::settings::log_file,
            ),
            kickers: Default::default(),
            mcp: crate::rack_mcp(),
            mcp_extensions: Vec::new(),
        }
    })
}

fn root(custom: Option<OsString>, base: Option<PathBuf>) -> Result<PathBuf, String> {
    if let Some(path) = custom.filter(|s| !s.is_empty()) {
        return Ok(path.into());
    }
    let base = base.ok_or("无法定位配置目录")?;
    let current = base.join("devicerack");
    let legacy = base.join("topo-hub");
    if !current.exists() && legacy.exists() {
        Ok(legacy)
    } else {
        Ok(current)
    }
}

fn prepare(storage: &Storage) -> Result<(), String> {
    let _guard = crate::assets::LOCK.lock().unwrap();
    let dir = storage.root();
    crate::assets::recover(dir)?;
    crate::assets::hosts(dir)?;
    crate::topology::load_locked(dir)?;
    crate::device::load_locked(dir)?;
    Ok(())
}

/// 两种 DR 宿主只在首次绑定默认地址和退出流程上不同。
pub async fn start(
    host: Option<String>,
    port: Option<u16>,
    fallback: &str,
) -> Result<(RackHost, String, u16), String> {
    let storage = Storage::open(root(std::env::var_os(CONFIG_DIR_ENV), dirs::config_dir())?)?;
    storage.install_host()?;
    storage
        .scope(start_in(&storage, host, port, fallback))
        .await
}

async fn start_in(
    storage: &Storage,
    host: Option<String>,
    port: Option<u16>,
    fallback: &str,
) -> Result<(RackHost, String, u16), String> {
    prepare(storage)?;
    let (host, port) = crate::listen::resolve_listen(host, port, fallback);
    let state = crate::TopoState::create(rack_service(storage));
    launch(state, host, port).await
}

pub(crate) async fn launch(
    state: crate::TopoState,
    host: String,
    port: u16,
) -> Result<(RackHost, String, u16), String> {
    let (http, https, port) = match listen(&state, &host, port).await {
        Ok(bound) => bound,
        Err(error) => {
            state.base.runtime.close().await?;
            return Err(error);
        }
    };
    let leases = state.leases.clone();
    let base = state.base.runtime.clone();
    let (stop, mut stopped) = tokio::sync::oneshot::channel();
    let sweep = tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(60));
        loop {
            tokio::select! {biased; _=&mut stopped=>break,_=tick.tick()=>{}}
            device_service::in_storage(base.storage.clone(), leases.sweep(&base)).await;
        }
    });
    let running = Running {
        http: Some(http),
        https,
        state,
        stop: Some(stop),
        sweep: Some(sweep),
    };
    Ok((RackHost(tokio::sync::Mutex::new(Some(running))), host, port))
}

async fn listen(
    state: &crate::TopoState,
    host: &str,
    port: u16,
) -> Result<(listener::HttpHandle, Option<listener::HttpsHandle>, u16), String> {
    let access = state.base.access.config();
    access.validate()?;
    let tls = if access.https_available() {
        Some((
            listener::acceptor(&access)?,
            listener::bind_https(host, access.tls_port).await?,
        ))
    } else {
        None
    };
    let addr = format!("{host}:{port}");
    let socket = tokio::net::TcpListener::bind(&addr)
        .await
        .map_err(|e| format!("WS 绑定 {addr} 失败: {e}"))?;
    let local = socket.local_addr().map_err(|e| e.to_string())?;
    state.base.devices.start();
    let app = crate::create_router(state.clone());
    let https = tls.map(|(acceptor, socket)| {
        listener::serve_https(
            device_service::mark_secure(app.clone()),
            socket,
            access.tls_port,
            acceptor,
        )
    });
    Ok((
        listener::serve_http(socket, app, &local.to_string()),
        https,
        local.port(),
    ))
}

struct Running {
    http: Option<listener::HttpHandle>,
    https: Option<listener::HttpsHandle>,
    state: crate::TopoState,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    sweep: Option<tokio::task::JoinHandle<()>>,
}

pub struct RackHost(tokio::sync::Mutex<Option<Running>>);
impl RackHost {
    pub async fn stop(&self) -> Result<(), String> {
        let mut slot = self.0.lock().await;
        let Some(host) = slot.as_mut() else {
            return Ok(());
        };
        let leases = &host.state.leases;
        leases.stop_grants();
        host.state.base.connections.cancel();
        if let Some(stop) = host.stop.take() {
            let _ = stop.send(());
        }
        let mut errors = Vec::new();
        if let Some(http) = host.http.take() {
            let https = host.https.take();
            tokio::join!(http.stop(), async {
                if let Some(handle) = https {
                    handle.server.stop().await
                }
            });
        }
        if tokio::time::timeout(
            std::time::Duration::from_secs(10),
            host.state.base.connections.shutdown(),
        )
        .await
        .is_err()
        {
            errors.push("WS / MCP session cleanup timed out".to_owned());
        }
        let limit = std::time::Duration::from_secs(10);
        if let Some(task) = host.sweep.as_mut() {
            match tokio::time::timeout(limit, task).await {
                Ok(result) => {
                    host.sweep = None;
                    if let Err(e) = result {
                        errors.push(format!("lease sweep: {e}"));
                    }
                }
                Err(_) => errors.push("lease sweep timeout".into()),
            }
        }
        let runtime = &host.state.base.runtime;
        if tokio::time::timeout(limit, leases.sweep(runtime))
            .await
            .is_err()
            || !leases.pending_ids().is_empty()
        {
            errors.push(format!("pending leases: {:?}", leases.pending_ids()));
        }
        if let Err(e) = runtime.close().await {
            errors.push(e);
        }
        if !errors.is_empty() {
            return Err(errors.join(", "));
        }
        *slot = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn both_hosts_stop() {
        for fallback in ["0.0.0.0", "127.0.0.1"] {
            let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
            let storage = Storage::open(&dir).unwrap();
            for _ in 0..2 {
                let (host, _, _) = storage
                    .scope(start_in(
                        &storage,
                        Some("127.0.0.1".into()),
                        Some(0),
                        fallback,
                    ))
                    .await
                    .unwrap();
                let (leases, sessions, devices) = {
                    let slot = host.0.lock().await;
                    let state = &slot.as_ref().unwrap().state;
                    state.base.manager.canon_key("COM19");
                    (
                        Arc::downgrade(&state.leases),
                        Arc::downgrade(&state.sessions),
                        Arc::downgrade(&state.base.devices),
                    )
                };
                host.stop().await.unwrap();
                host.stop().await.unwrap();
                assert!(leases.upgrade().is_none());
                assert!(sessions.upgrade().is_none());
                assert!(devices.upgrade().is_none());
            }
            std::fs::remove_dir_all(dir).unwrap();
        }
    }

    #[test]
    fn directory_precedence() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let resolve = |custom| root(custom, Some(dir.clone())).unwrap();
        assert_eq!(resolve(None), dir.join("devicerack"));
        std::fs::create_dir_all(dir.join("topo-hub")).unwrap();
        assert_eq!(resolve(None), dir.join("topo-hub"));
        assert_eq!(resolve(Some(OsString::new())), dir.join("topo-hub"));
        std::fs::create_dir_all(dir.join("devicerack")).unwrap();
        assert_eq!(resolve(None), dir.join("devicerack"));
        assert_eq!(resolve(Some(dir.join("custom").into())), dir.join("custom"));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn interrupted_edit_recovers_before_registry_load() {
        use crate::device::{self, Channel, DeviceInput, SshChannelConfig};
        let input = |host: &str| {
            let mut ssh = SshChannelConfig::ssh_fixture("stable");
            ssh.host = host.into();
            DeviceInput {
                name: "rack".into(),
                model: String::new(),
                location: String::new(),
                channels: vec![Channel::Ssh(ssh)],
            }
        };
        const CHILD: &str = "RACK_TEST_INTERRUPTED_EDIT_DIR";
        if let Some(path) = std::env::var_os(CHILD) {
            let storage = Storage::open(path).unwrap();
            let state = rack_service(&storage);
            let id = crate::device::load_locked(storage.root()).unwrap()[0]
                .id
                .clone();
            crate::assets::CRASH_SECOND.with(|v| v.set(true));
            device::update(&id, &input("192.0.2.2"), &state).unwrap();
            panic!("missing interruption");
        }
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let storage = Storage::open(&dir).unwrap();
        let state = rack_service(&storage);
        let dev = device::create(&input("192.0.2.1"), &state).unwrap();
        drop(state);
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "startup::tests::interrupted_edit_recovers_before_registry_load",
            ])
            .env(CHILD, &dir)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73));
        assert!(std::fs::read_to_string(dir.join("devices.json"))
            .unwrap()
            .contains("192.0.2.2"));
        for _ in 0..2 {
            prepare(&storage).unwrap();
        }
        let state = rack_service(&storage);
        assert_eq!(device::load_locked(&dir).unwrap(), vec![dev.clone()]);
        assert_eq!(state.ssh.registry_snapshot()[0].host, "192.0.2.1");
        device::update(&dev.id, &input("192.0.2.2"), &state).unwrap();
        let restarted = rack_service(&storage);
        let hosts = restarted.ssh.registry_snapshot();
        assert_eq!(hosts.len(), 1);
        assert_eq!(hosts[0].id, "stable");
        assert_eq!(hosts[0].host, "192.0.2.2");
        assert_eq!(hosts, crate::assets::hosts(&dir).unwrap());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn interrupted_legacy_migration_preserves_references() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let storage = Storage::open(&dir).unwrap();
        let path = dir.join("topologies.json");
        let old = serde_json::to_vec(
            &(0..2)
                .map(|i| {
                    serde_json::json!({
                        "id":format!("topo-{i}"),"name":format!("lab-{i}"),
                        "created_at":"t","updated_at":"t","members":[{"kind":"port","key":"COM4"}]
                    })
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        std::fs::write(&path, &old).unwrap();
        crate::assets::FAIL_SECOND.with(|f| f.set(true));
        assert!(prepare(&storage).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), old);
        assert!(!dir.join("devices.json").exists());
        prepare(&storage).unwrap();
        let migrated = std::fs::read(&path).unwrap();
        prepare(&storage).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), migrated);
        let devices = crate::device::load_locked(&dir).unwrap();
        assert_eq!(devices.len(), 1);
        let list = crate::topology::load_locked(&dir).unwrap();
        assert_eq!(list.len(), 2);
        assert!(list.iter().all(|t| t.members[0].device == devices[0].id));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn invalid_recovery_record_blocks_startup() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let storage = Storage::open(&dir).unwrap();
        let journal = dir.join(".rack-rollback.json");
        std::fs::write(&journal, "broken").unwrap();
        assert!(prepare(&storage).is_err());
        assert_eq!(std::fs::read_to_string(&journal).unwrap(), "broken");
        assert!(!dir.join("settings.json").exists());
        std::fs::remove_dir_all(dir).unwrap();
    }
}
