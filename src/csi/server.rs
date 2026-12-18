//! CSI gRPC server over a Unix domain socket.

use std::path::Path;

use crate::core::error::AppError;
use crate::csi::controller::CsiController;
use crate::csi::identity::CsiIdentity;
use crate::csi::node::CsiNode;
use crate::proto::csi::controller_server::ControllerServer;
use crate::proto::csi::identity_server::IdentityServer;
use crate::proto::csi::node_server::NodeServer;

/// Removes a stale socket file, if any, then serves the CSI identity,
/// controller and node services on `socket_path`.
pub async fn serve_csi(
    socket_path: &Path,
    identity: CsiIdentity,
    controller: CsiController,
    node: CsiNode,
) -> Result<(), AppError> {
    serve_csi_with_shutdown(
        socket_path,
        identity,
        controller,
        node,
        std::future::pending::<()>(),
    )
    .await
}

/// Serves CSI until `shutdown` resolves. Used by the node plugin to stop
/// accepting calls and then let the exporter drain in-flight NBD requests.
pub async fn serve_csi_with_shutdown<F>(
    socket_path: &Path,
    identity: CsiIdentity,
    controller: CsiController,
    node: CsiNode,
    shutdown: F,
) -> Result<(), AppError>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    if socket_path.exists() {
        std::fs::remove_file(socket_path).map_err(|error| {
            AppError::Configuration(format!(
                "cannot remove existing CSI socket {}: {error}",
                socket_path.display()
            ))
        })?;
    }
    if let Some(parent) = socket_path.parent() {
        std::fs::create_dir_all(parent).map_err(|error| {
            AppError::Configuration(format!(
                "cannot create CSI socket directory {}: {error}",
                parent.display()
            ))
        })?;
    }
    let listener = tokio::net::UnixListener::bind(socket_path).map_err(|error| {
        AppError::Configuration(format!(
            "cannot bind CSI socket {}: {error}",
            socket_path.display()
        ))
    })?;
    let stream = tokio_stream::wrappers::UnixListenerStream::new(listener);
    tracing::info!(socket = %socket_path.display(), "CSI server listening");
    tonic::transport::Server::builder()
        .add_service(IdentityServer::new(identity))
        .add_service(ControllerServer::new(controller))
        .add_service(NodeServer::new(node))
        .serve_with_incoming_shutdown(stream, shutdown)
        .await
        .map_err(|error| AppError::Internal(format!("CSI server failed: {error}")))
}
