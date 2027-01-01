use nodus_config::NodusConfig;
use tokio::net::TcpListener;
use tracing::{Level, info};
use tracing_subscriber::FmtSubscriber;

fn log_level(level: &str) -> Level {
    match level.to_lowercase().as_str() {
        "trace" => Level::TRACE,
        "debug" => Level::DEBUG,
        "warn" => Level::WARN,
        "error" => Level::ERROR,
        _ => Level::INFO,
    }
}

async fn shutdown_signal() -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result?,
            _ = sigterm.recv() => {}
        }
        Ok(())
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // This offline probe must precede configuration, socket and storage access.
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("--storage-reader")) {
        println!("nodusdb:wal-v2:sst-checksums-v1:read-fence-v8");
        return Ok(());
    }

    // Config layering: defaults <- TOML file (NODUS_CONFIG or ./nodus.toml) <- env.
    let config_path = std::env::var("NODUS_CONFIG").unwrap_or_else(|_| "nodus.toml".to_string());
    let config = NodusConfig::load(&config_path)?;

    let subscriber = FmtSubscriber::builder()
        .with_max_level(log_level(&config.observability.log_level))
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("setting default subscriber failed");

    info!("Starting nodusd server...");
    if config.tls.enabled {
        info!("TLS configured (termination wired separately)");
    }

    // Install OpenTelemetry trace export when an OTLP endpoint is configured.
    let _otel_provider = match &config.observability.otlp_endpoint {
        Some(endpoint) => {
            info!("Exporting traces via OTLP to {endpoint}");
            Some(nodus_telemetry::init_otlp(endpoint)?)
        }
        None => None,
    };

    let pgwire_listener = TcpListener::bind(&config.server.pgwire_addr).await?;
    let http_listener = TcpListener::bind(&config.server.http_addr).await?;

    info!(
        "Listening on http://{} and PGWire on {}",
        config.server.http_addr, config.server.pgwire_addr
    );

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(());

    tokio::spawn(async move {
        match shutdown_signal().await {
            Ok(()) => {
                info!("Received Ctrl-C or SIGTERM, shutting down gracefully...");
                let _ = shutdown_tx.send(());
            }
            Err(error) => {
                tracing::error!(%error, "shutdown signal handler failed");
            }
        }
    });

    let handle =
        nodus_server::run_server_with_config(pgwire_listener, http_listener, config, shutdown_rx)
            .await?;

    let _ = tokio::try_join!(handle.pgwire_task, handle.http_task)?;

    // Let the background loops (MVCC GC, WAL archiver) finish their current pass
    // after the shutdown signal instead of being abandoned mid-flight.
    for task in handle.background_tasks {
        let _ = task.await;
    }

    Ok(())
}
