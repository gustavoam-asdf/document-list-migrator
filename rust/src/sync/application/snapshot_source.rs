use std::future::Future;
use std::path::PathBuf;

use crate::sync::domain::entity::{Entity, PerEntity};
use crate::sync::domain::line_reader::BoxLineReader;
use crate::sync::domain::source_version::SourceVersion;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedSnapshot {
	pub id: String,
	pub files: PerEntity<PathBuf>,
	pub rows: PerEntity<u64>,
	pub parse_rejects: PerEntity<u64>,
}

pub trait SnapshotSource {
	// Huella de la publicación actual, sin descargarla.
	fn current_version(&self) -> impl Future<Output = SourceVersion>;
	// Descarga el padrón y deja un archivo ordenado por clave por entidad.
	fn prepare(&self, id: &str) -> impl Future<Output = anyhow::Result<PreparedSnapshot>>;
	/// # Errors
	/// Falla si el snapshot preparado no se puede abrir.
	fn read(&self, snapshot: &PreparedSnapshot, entity: Entity) -> anyhow::Result<BoxLineReader>;
}
