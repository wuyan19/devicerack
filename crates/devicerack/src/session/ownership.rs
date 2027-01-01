use super::*;
use crate::{
    device::DeviceInput,
    lease::{LeaseConfig, Scope},
    test_support::*,
};
use ss_core::{PortIo, PortOpener, SerialConfig, SerialError};
use std::io;
#[derive(Clone, Default)]
struct Fake(
    Arc<Mutex<Vec<u8>>>,
    Arc<
        Mutex<
            Option<(
                bool,
                tokio::sync::oneshot::Sender<()>,
                std::sync::mpsc::Receiver<()>,
            )>,
        >,
    >,
    Arc<std::sync::atomic::AtomicBool>,
);
impl Fake {
    fn pause(
        &self,
        opening: bool,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (start, wait) = tokio::sync::oneshot::channel();
        let (go, recv) = std::sync::mpsc::channel();
        *self.1.lock().unwrap() = Some((opening, start, recv));
        (wait, go)
    }
    fn block(&self, opening: bool) {
        let mut slot = self.1.lock().unwrap();
        if slot.as_ref().is_some_and(|s| s.0 == opening) {
            let (_, start, recv) = slot.take().unwrap();
            drop(slot);
            start.send(()).unwrap();
            recv.recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
        }
    }
}
impl io::Read for Fake {
    fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
        std::thread::sleep(std::time::Duration::from_millis(3));
        Err(io::ErrorKind::TimedOut.into())
    }
}
impl io::Write for Fake {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.block(false);
        self.0.lock().unwrap().extend(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl PortIo for Fake {
    fn write_mode(&self) -> ss_core::port_io::WriteMode {
        if self.2.load(std::sync::atomic::Ordering::Relaxed) {
            ss_core::port_io::WriteMode::LocalSerial
        } else {
            ss_core::port_io::WriteMode::Serial
        }
    }
    fn try_clone(&self) -> io::Result<Box<dyn PortIo>> {
        Ok(Box::new(self.clone()))
    }
}
impl PortOpener for Fake {
    fn open(&self, _: &str, _: &SerialConfig) -> Result<Box<dyn PortIo>, SerialError> {
        self.block(true);
        Ok(Box::new(self.clone()))
    }
}
fn fixture() -> (
    device_service::ServiceState,
    Arc<LeaseManager>,
    Arc<SessionManager>,
    Fake,
) {
    ensure_test_config_dir();
    reset_stores();
    let mut state = make_state();
    let fake = Fake::default();
    state.runtime.manager = Arc::new(ss_core::SerialManager::new(
        state.event_bus.clone(),
        Arc::new(fake.clone()),
    ));
    let leases = LeaseManager::new(
        LeaseConfig::default(),
        tokio::sync::broadcast::channel(16).0,
    );
    let sm = SessionManager::new(leases.clone());
    leases.attach_sessions(sm.clone());
    (state, leases, sm, fake)
}
fn seed(state: &DeviceRuntime, port: &str) -> Scope {
    let dev = device::create(
        &DeviceInput {
            name: port.into(),
            model: String::new(),
            location: String::new(),
            channels: vec![Channel::Serial {
                port: port.into(),
                config: Default::default(),
            }],
        },
        state,
    )
    .unwrap();
    Scope {
        topology: None,
        devices: vec![dev.id],
        endpoints: vec![],
    }
}
#[tokio::test]
async fn lazy_expiry() {
    let _guard = STORE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (state, l, sm, _) = fixture();
    let scope = seed(&state, "COM72");
    for trigger in 0..4 {
        let lease = l.acquire("owner", "test", &scope, None).unwrap();
        sm.open(&lease.id, "COM72", Default::default(), &state)
            .await
            .unwrap();
        sm.append_shadow(&lease.id, "COM72", b"old");
        let mut events = state.event_bus.subscribe();
        l.force_expire(&lease.id);
        match trigger {
            0 => assert!(l.list().is_empty()),
            1 => {
                let new = l.acquire("owner", "test", &scope, None).unwrap();
                l.release(&new.id, "owner").unwrap();
            }
            2 => assert!(l.renew(&lease.id, "owner", None).is_err()),
            _ => assert!(l.release(&lease.id, "owner").is_err()),
        }
        // Simulate cancellation while a previous opener still owns the lease lock.
        {
            let _lock = sm.lock(&lease.id).await;
            let interrupted = l.sweep(&state);
            tokio::pin!(interrupted);
            assert!(futures_util::poll!(&mut interrupted).is_pending());
        }
        l.sweep(&state).await;
        l.sweep(&state).await;
        let mut closed = 0;
        while let Ok(event) = events.try_recv() {
            if matches!(event, ss_core::SerialEvent::PortClosed { .. }) {
                closed += 1;
            }
        }
        assert_eq!(closed, 1);
        let count = state.manager.holder_count("COM72").await;

        assert_eq!(count, None, "trigger {trigger}");
        assert!(sm.sessions.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn late_open_and_queued_write() {
    let _guard = STORE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    for who in ["a", "b"] {
        let (state, l, sm, fake) = fixture();
        fake.2
            .store(who == "a", std::sync::atomic::Ordering::Relaxed);
        let port = "COM73";
        let scope = seed(&state, port);
        let first = l.acquire("a", "test", &scope, None).unwrap();
        let (start, resume) = fake.pause(true);
        let open = sm.open(&first.id, port, Default::default(), &state);
        tokio::pin!(open);
        assert!(futures_util::poll!(&mut open).is_pending());
        start.await.unwrap();
        l.release(&first.id, "a").unwrap();
        let second = l.acquire("a", "test", &scope, None).unwrap();
        let tools = crate::mcp_topo::TopoTools {
            leases: l.clone(),
            sessions: sm.clone(),
            bus: tokio::sync::broadcast::channel(8).0,
        };
        let script =
            device_service::mcp_ext::McpExtension::script_gate(&tools, Some("a"), &state).unwrap();
        assert!(script(port).is_ok());
        resume.send(()).unwrap();
        assert!(open.await.is_err());
        assert_eq!(state.manager.holder_count(port).await, None);
        sm.open(&second.id, port, Default::default(), &state)
            .await
            .unwrap();
        let (start, resume) = fake.pause(false);
        let send = |id, data| sm.send_and_collect(id, port, data, false, 0, 0, 32, &state);
        let busy = send(&second.id, "started");
        tokio::pin!(busy);
        assert!(futures_util::poll!(&mut busy).is_pending());
        start.await.unwrap();
        let old = send(&second.id, "stale");
        tokio::pin!(old);
        assert!(futures_util::poll!(&mut old).is_pending());
        l.release(&second.id, "a").unwrap();
        let third = l.acquire(who, "test", &scope, None).unwrap();
        let other_root = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let other = device_service::config::Storage::open(&other_root).unwrap();
        assert!(other.with(|| script(port)).is_err());
        assert!(!other_root.join("audit.jsonl").exists());
        std::fs::remove_dir_all(other_root).unwrap();
        let audit =
            std::fs::read_to_string(state.storage.as_ref().unwrap().root().join("audit.jsonl"))
                .unwrap();
        let last: serde_json::Value = serde_json::from_str(audit.lines().last().unwrap()).unwrap();
        assert_eq!(last["event"], "write_denied");
        assert_eq!(last["lease_id"], second.id);
        sm.open(&third.id, port, Default::default(), &state)
            .await
            .unwrap();
        let fresh = sm.send_and_collect(&third.id, port, "fresh", false, 0, 0, 32, &state);
        tokio::pin!(fresh);
        assert!(futures_util::poll!(&mut fresh).is_pending());
        resume.send(()).unwrap();
        busy.await.unwrap();
        assert!(old.await.is_err());
        fresh.await.unwrap();
        l.sweep(&state).await;
        assert_eq!(state.manager.holder_count(port).await, Some(1));
        l.force_release(&third.id, &state).await.unwrap();
        assert_eq!(state.manager.holder_count(port).await, None);
        assert_eq!(&*fake.0.lock().unwrap(), b"startedfresh");
    }
}
#[tokio::test]
async fn independent_holders_survive_device_deletion() {
    let _guard = STORE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (state, l, sm, fake) = fixture();
    let scope = seed(&state, "COM74");
    let other = seed(&state, "COM75");
    let a = l.acquire("a", "test", &scope, None).unwrap();
    let b = l.acquire("a", "test", &other, None).unwrap();
    let existing = ss_core::SessionId::next();
    state
        .manager
        .acquire("COM74".into(), Default::default(), existing)
        .await
        .unwrap();
    for _ in 0..2 {
        sm.open(&a.id, "COM74", Default::default(), &state)
            .await
            .unwrap();
    }
    sm.open(&b.id, "COM75", Default::default(), &state)
        .await
        .unwrap();
    sm.append_shadow(&b.id, "COM75", b"kept");
    assert_eq!(state.manager.holder_count("COM74").await, Some(2));
    device::update(
        &scope.devices[0],
        &DeviceInput {
            name: "moved".into(),
            model: String::new(),
            location: String::new(),
            channels: vec![Channel::Serial {
                port: "COM78".into(),
                config: Default::default(),
            }],
        },
        &state,
    )
    .unwrap();
    sm.open(&a.id, "COM78", Default::default(), &state)
        .await
        .unwrap();
    device::delete(&scope.devices[0], &state).unwrap();
    l.force_release(&a.id, &state).await.unwrap();
    assert_eq!(state.manager.holder_count("COM74").await, Some(1));
    assert_eq!(state.manager.holder_count("COM78").await, None);
    assert_eq!(sm.shadow_len(&b.id, "COM75"), 4);
    sm.send_and_collect(&b.id, "COM75", "live", false, 0, 0, 32, &state)
        .await
        .unwrap();
    state.manager.release_all(existing).await;
    l.force_release(&b.id, &state).await.unwrap();
    assert!(state.manager.list_open_ports().await.is_empty());
    assert_eq!(&*fake.0.lock().unwrap(), b"live");
}

#[path = "mcp_client.rs"]
mod http;
#[tokio::test]
async fn transport_ends_only_its_own_leases() {
    use http::*;
    use serde_json::json;
    use tokio::time::{timeout, Duration};
    let _guard = STORE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (mut state, l, sm, fake) = fixture();
    seed(&state, "COM76");
    seed(&state, "COM77");
    seed(&state, "COM79");
    state.mcp.callable = device_service::mcp::SERIAL_V1;
    state
        .mcp_extensions
        .push(Arc::new(crate::mcp_topo::TopoTools {
            leases: l.clone(),
            sessions: sm.clone(),
            bus: tokio::sync::broadcast::channel(8).0,
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = device_service::base_router(state.clone())
        .into_make_service_with_connect_info::<std::net::SocketAddr>();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let a = session_id_of(&initialize(addr).await.1);
    let b = session_id_of(&initialize(addr).await.1);
    let invoke = |name: &'static str, args: serde_json::Value| {
        let token = a.clone();
        async move {
            let msg = json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":name,"arguments":args}});
            let body = post_mcp(addr, &[("Mcp-Session-Id", &token)], &msg.to_string())
                .await
                .2;
            let result = first_message(&body);
            assert!(
                result["result"]["content"].is_array() && result["result"]["isError"] != true,
                "{result}"
            );
        }
    };
    for expire in [false, true] {
        let token = "standalone-owner";
        invoke("acquire_lease", json!({"devices":["COM79"],"token":token})).await;
        invoke("port_open", json!({"port":"COM79","token":token})).await;
        let lease = l.of_token(token).pop().unwrap();
        assert_eq!(state.manager.holder_count("COM79").await, Some(1));
        if expire {
            l.force_expire(&lease.id);
            l.sweep(&state).await;
        } else {
            invoke("release_lease", json!({"lease_id":lease.id,"token":token})).await;
        }
        assert!(state.mcp.session_of(token).is_none());
        assert_eq!(state.manager.holder_count("COM79").await, None);
    }
    invoke("acquire_lease", json!({"devices":["COM76"]})).await;
    invoke("acquire_lease", json!({"devices":["COM77"],"token":b})).await;
    invoke("open_session", json!({"device":"COM77","token":b})).await;
    invoke("port_open", json!({"port":"COM77","token":b})).await;
    invoke("list_my_leases", json!({"token":a})).await;
    assert_eq!(l.of_token(&a).len(), 1);
    assert_eq!(l.of_token(&b).len(), 1);
    assert_eq!(state.manager.holder_count("COM77").await, Some(1));
    // An SSE disconnect is not a session DELETE.
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream.write_all(format!("GET /mcp HTTP/1.1\r\nHost: {addr}\r\nAccept: text/event-stream\r\nMcp-Session-Id: {a}\r\n\r\n").as_bytes()).await.unwrap();
    let mut head = [0; 12];
    timeout(Duration::from_secs(3), stream.read_exact(&mut head))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&head, b"HTTP/1.1 200");
    drop(stream);
    invoke("list_my_leases", json!({})).await;
    assert_eq!(l.of_token(&a).len(), 1);
    for token in [&a, &b] {
        let status = request_mcp("DELETE", addr, &[("Mcp-Session-Id", token)], "")
            .await
            .0;
        assert!(status.contains("202"));
        timeout(Duration::from_secs(3), async {
            while !l.of_token(token).is_empty()
                || (token == &b && !sm.sessions.lock().unwrap().is_empty())
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        if token == &a {
            assert_eq!(l.of_token(&b).len(), 1);
            assert_eq!(state.manager.holder_count("COM77").await, Some(1));
        }
    }
    assert_eq!(state.manager.holder_count("COM77").await, None);
    // Leave a real HTTP handler inside acquire while DELETE terminates its worker.
    let h = session_id_of(&initialize(addr).await.1);
    let headers = [("Mcp-Session-Id", h.as_str())];
    let msg = json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"acquire_lease","arguments":{"devices":["COM76"]}}});
    post_mcp(addr, &headers, &msg.to_string()).await;
    assert_eq!(l.of_token(&h).len(), 1);
    let (started, resume) = fake.pause(true);
    let msg = json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"open_session","arguments":{"device":"COM76"}}}).to_string();
    let opening = post_mcp(addr, &headers, &msg);
    tokio::pin!(opening);
    tokio::select! {
        result=timeout(Duration::from_secs(3),started)=>result.unwrap().unwrap(),
        _=&mut opening=>panic!("opening finished before barrier"),
    }
    let deleted = request_mcp("DELETE", addr, &headers, "").await;
    resume.send(()).unwrap();
    assert!(deleted.0.contains("202"));
    timeout(Duration::from_secs(5), async {
        while !l.of_token(&h).is_empty() || !sm.sessions.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(state.manager.holder_count("COM76").await, None);
    server.abort();
}

#[tokio::test]
async fn host_reclaims_pending_and_active_sessions() {
    let _guard = STORE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (base, _, _, _) = fixture();
    let state = crate::TopoState::create(base);
    let (host, _, port) = crate::startup::launch(state.clone(), "127.0.0.1".into(), 0)
        .await
        .unwrap();
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    // Leave an initialized MCP client connected across terminal shutdown.
    let token = http::session_id_of(&http::initialize(addr).await.1);
    assert!(!token.is_empty());
    let sessions = Arc::downgrade(&state.sessions);
    let leases = Arc::downgrade(&state.leases);
    for port in ["COM71", "COM72"] {
        let scope = seed(&state.base, port);
        let lease = state.leases.acquire("owner", "test", &scope, None).unwrap();
        state
            .sessions
            .open(&lease.id, port, Default::default(), &state.base)
            .await
            .unwrap();
        if port == "COM71" {
            state.leases.release(&lease.id, "owner").unwrap();
        }
    }
    host.stop().await.unwrap();
    host.stop().await.unwrap();
    assert!(state.sessions.sessions.lock().unwrap().is_empty());
    assert!(state.leases.pending_ids().is_empty());
    assert!(state.leases.list().is_empty());
    assert!(state.base.manager.snapshot_open_states().await.is_empty());
    assert!(state
        .leases
        .acquire("owner", "test", &seed(&state.base, "COM73"), None)
        .is_err());
    drop(state);
    assert!(sessions.upgrade().is_none() && leases.upgrade().is_none());
    assert!(tokio::net::TcpListener::bind(addr).await.is_ok());
}
