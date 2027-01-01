//! 测试辅助（单元与集成测试共用）：ServiceState 组装（RealPortOpener + SSH fixture）
//! 与配置目录隔离。生产代码不引用本模块。

use ss_core::{EventBus, RealPortOpener, SerialManager};
use device_service::address::AddressResolver;
use device_service::device::DeviceClientManager;
use device_service::ssh::{SshAuthRecord, SshEndpointRecord, SshHostRecord, SshManager};
use device_service::ServiceState;
use std::sync::Arc;
use tokio::sync::broadcast;

/// 每个测试可执行文件独占一个临时根。旧的无参函数与生产宿主走同一入口。
fn test_root() -> &'static device_service::config::Storage {
    static ROOT: std::sync::OnceLock<device_service::config::Storage> = std::sync::OnceLock::new();
    ROOT.get_or_init(|| {
        let path = std::env::temp_dir().join(format!("devicerack-test-{}",uuid::Uuid::new_v4()));
        device_service::config::Storage::open(path).unwrap()
    })
}

pub fn ensure_test_config_dir() {
    test_root().install_host().unwrap();
}

/// 全局 store 测试锁：device/topology/lease 三个模块的测试共享 devices.json /
/// topologies.json（资源独占校验跨文件生效），必须全局串行；此前各模块各持
/// 一把锁，跨模块互踩 + 失败泄漏的旧数据毒化下一轮（COM4/ssh-x1 被上个运行
/// 的残留设备占住）。每测先清三份库。
pub static STORE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub fn reset_stores() {
    let dir = test_root().root();
    let _ = std::fs::remove_file(dir.join("ssh_hosts.json"));
    let _ = std::fs::remove_file(dir.join("devices.json"));
    let _ = std::fs::remove_file(dir.join("topologies.json"));
}

/// 测试名后缀（进程内自增 + pid，多测试并行不撞名）。
pub fn unique_name(prefix: &str) -> String {
    static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    format!("{}-{}-{}", prefix, std::process::id(), n)
}

/// SSH fixture：两台设备。ssh-x1（昵称「车间网关」，shell 端点带别名「控制台」）、
/// ssh-x2（无昵称，shell）。成员定型/展示逻辑测试的数据源。
pub fn ssh_with_entries() -> Arc<SshManager> {
    let m = SshManager::empty();
    m.update_registry(vec![
        SshHostRecord {
            mac: None,
            sudo: None,
            allow_legacy_mac: false,
            id: "ssh-x1".into(),
            host: "192.0.2.70".into(),
            port: 22,
            username: "root".into(),
            nickname: Some("车间网关".into()),
            auth: SshAuthRecord::Password {
                password: "pw".into(),
            },
            endpoints: vec![SshEndpointRecord {
                name: "shell".into(),
                r#type: "shell".into(),
                alias: Some("控制台".into()),
            }],
        },
        SshHostRecord {
            mac: None,
            sudo: None,
            allow_legacy_mac: false,
            id: "ssh-x2".into(),
            host: "192.0.2.71".into(),
            port: 22,
            username: "pi".into(),
            nickname: None,
            auth: SshAuthRecord::Agent,
            endpoints: vec![SshEndpointRecord {
                name: "shell".into(),
                r#type: "shell".into(),
                alias: None,
            }],
        },
    ]);
    Arc::new(m)
}

/// 测试 ServiceState（SSH 换成有内容的 fixture，
/// 且 state.ssh 与 AddressResolver 共用同一实例——别名解析与 has_host 同源）。
pub fn make_state() -> ServiceState {
    let event_bus = Arc::new(EventBus::new(16));
    let (meta_tx, _) = broadcast::channel(16);
    let (script_tx, _) = broadcast::channel(16);
    let devices = Arc::new(DeviceClientManager::empty(
        script_tx.clone(),
        "inst-topo-test",
    ));
    let ssh = ssh_with_entries();
    let addresses = Arc::new(AddressResolver::new(
        Arc::clone(&devices),
        Arc::clone(&ssh),
        meta_tx.clone(),
        "inst-topo-test".into(),
    ));
    let manager = Arc::new(SerialManager::with_key_resolver(
        event_bus.clone(),
        Arc::new(RealPortOpener),
        addresses.key_resolver_fn(),
    ));
    ServiceState {
        connections: Default::default(),
        runtime: device_runtime::DeviceRuntime {
            storage: Some(test_root().clone()),
            manager,
            event_bus,
            meta_bus: Arc::new(meta_tx),
            devices,
            ssh,
            addresses,
            instance_id: "inst-topo-test".into(),
        },
        mcp: crate::rack_mcp(),
        scripts: device_service::ScriptHost { script_bus: Arc::new(script_tx), ..device_service::ScriptHost::new(false,4,|_,_|None) },
        kickers: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        mcp_extensions: Vec::new(),
        access: Default::default(),
        port_groups: Arc::new(device_service::port_groups::PortGroupsStore::memory("inst-topo-test")),
    }
}
