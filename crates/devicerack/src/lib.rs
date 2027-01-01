//! devicerack：AI 设备调试的拓扑管理平台。
//!
//! 组合形态（设计文档 §2 P0）：复用 device-service 的共享运行时与基础路由
//! （/ws、/api/ports、/mcp），叠加拓扑域（REST + SSE + MCP 工具集），
//! 自嵌 ui-rack 控制台 SPA。不依赖 tauri-app。

pub mod api;
mod assets;
mod startup;
pub use startup::{start, RackHost};
pub mod audit;
pub mod device;
pub mod events;
pub mod lease;
pub mod listen;
pub mod mcp_topo;
pub mod session;
pub mod settings;
pub mod test_support;
pub mod topology;

pub use api::TopoState;

// Frozen from SS 0.26.2 (fcd1f3b), skills/serial-studio-script/SKILL.md and mcp.rs.
// DR retains the original wire version and hidden compatibility calls.
fn rack_mcp() -> device_service::mcp::Registration {
    device_service::mcp::Registration::new(
        "devicerack",
        "0.26.2",
        include_str!("usage.md"),
        include_str!("script-guide.md"),
    )
}

use axum::body::Body;
use axum::extract::Request;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use rust_embed::RustEmbed;

/// 内嵌前端（ui-rack/dist，编译期打入；build.rs 保证目录存在——未构建时为占位页）。
#[derive(RustEmbed)]
#[folder = "../../ui-rack/dist"]
struct WebAsset;

/// 静态资源 + SPA 回退（DR 控制台）。
async fn serve_web(req: Request) -> Response {
    let path = req.uri().path().trim_start_matches('/');
    if !path.is_empty() {
        if let Some(file) = WebAsset::get(path) {
            return asset_response(path, file);
        }
    }
    match WebAsset::get("index.html") {
        Some(file) => asset_response("index.html", file),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

fn asset_response(path: &str, file: rust_embed::EmbeddedFile) -> Response {
    let ct = mime_guess::from_path(path)
        .first_or_octet_stream()
        .to_string();
    let mut res = Response::new(Body::from(file.data.into_owned()));
    res.headers_mut()
        .insert(header::CONTENT_TYPE, ct.parse().unwrap());
    res
}

/// 组装完整路由：device-service 基础路由（/mcp 已注入拓扑+租约工具扩展与写闸）
/// + 拓扑/租约 REST + SSE + 自嵌 SPA fallback。
pub fn create_router(state: TopoState) -> Router {
    device_service::base_router(state.base.clone())
        .merge(
            api::routes()
                .layer(axum::middleware::from_fn_with_state(
                    state.base.storage.clone(),
                    device_service::storage_layer,
                ))
                .with_state(state),
        )
        .fallback(serve_web)
}
