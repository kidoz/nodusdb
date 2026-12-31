use axum::{Router, routing::get};
use tower_http::services::{ServeDir, ServeFile};

/// Serve installed assets independently of the server working directory.
/// Development builds use the checkout that produced the binary.
pub fn web_console_routes() -> Router {
    // The cluster overview API lives in `nodus_monitoring`, which owns the live
    // `ClusterState`. The console serves its own assets here.

    // Serve the frontend static files. Fall back to index.html for SPA routing.
    let root = console_root(std::env::var_os("NODUS_CONSOLE_DIR"));
    let serve_dir = ServeDir::new(&root).not_found_service(ServeFile::new(root.join("index.html")));

    Router::new()
        .route("/console/health", get(|| async { "Web Console OK" }))
        .fallback_service(serve_dir)
}

fn console_root(configured: Option<std::ffi::OsString>) -> std::path::PathBuf {
    if let Some(path) = configured
        .map(std::path::PathBuf::from)
        .filter(|p| p.is_absolute())
    {
        return path;
    }
    if cfg!(debug_assertions) {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../frontend/dist")
    } else {
        "/usr/local/share/nodusdb/console".into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn relative_asset_roots_never_follow_the_working_directory() {
        assert!(console_root(None).is_absolute());
        assert_eq!(
            console_root(Some("frontend/dist".into())),
            console_root(None)
        );
        let pinned = std::env::temp_dir().join("nodus-console");
        assert_eq!(console_root(Some(pinned.clone().into_os_string())), pinned);
    }
}
