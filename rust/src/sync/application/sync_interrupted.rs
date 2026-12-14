#[derive(Debug, thiserror::Error)]
#[error("sync interrumpido: {0}")]
pub struct SyncInterrupted(pub String);
