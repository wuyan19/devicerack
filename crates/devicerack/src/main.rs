//! devicerack 服务进程：组合 device-service 数据面 + 设备/拓扑/租约域 + 控制台 SPA。

use clap::Parser;

#[derive(Parser)]
#[command(name = "devicerack", version, about = "AI 设备调试的网络设备管理平台")]
struct Args {
    /// 监听地址；缺省读 settings.json（其缺省 0.0.0.0）
    #[arg(long)]
    host: Option<String>,
    /// 监听端口；缺省读 settings.json（其缺省 18800，错开 serial-studio 的 18700）
    #[arg(long)]
    port: Option<u16>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let (supervisor, host, port) = devicerack::start(args.host, args.port, "0.0.0.0")
        .await
        .map_err(anyhow::Error::msg)?;
    tracing::info!(
        "devicerack: http://{host}:{port}/ · MCP http://{host}:{port}/mcp · 配置目录 {}",
        device_service::config::config_dir()
            .map(|d| d.display().to_string())
            .unwrap_or_else(|| "(未定位)".into())
    );

    shutdown_signal().await;
    supervisor.stop().await.map_err(anyhow::Error::msg)?;
    tracing::info!("已关闭");
    Ok(())
}

#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal;
    let ctrl_c = async {
        signal::ctrl_c().await.unwrap();
    };
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .unwrap()
            .recv()
            .await;
    };
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    tokio::signal::ctrl_c().await.unwrap();
}
