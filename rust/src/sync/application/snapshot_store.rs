use std::collections::HashSet;
use std::future::Future;

use crate::sync::application::snapshot_source::PreparedSnapshot;
use crate::sync::domain::entity::Entity;
use crate::sync::domain::line_reader::BoxLineReader;
use crate::sync::domain::source_version::SourceVersion;

pub trait SnapshotStore {
	fn exists(&self, id: &str) -> impl Future<Output = anyhow::Result<bool>>;
	fn read(&self, id: &str, entity: Entity) -> impl Future<Output = anyhow::Result<BoxLineReader>>;
	fn save(&self, snapshot: &PreparedSnapshot, source_version: &SourceVersion) -> impl Future<Output = anyhow::Result<()>>;
	// De qué publicación salió el snapshot; `Unknown` si no existe o no lo registró.
	fn source_version(&self, id: &str) -> impl Future<Output = anyhow::Result<SourceVersion>>;
	fn prune_except(&self, keep: &HashSet<String>) -> impl Future<Output = anyhow::Result<()>>;
}
