use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::future::ready;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::PathBuf;

use document_list_migrator::sync::application::snapshot_source::{PreparedSnapshot, SnapshotSource};
use document_list_migrator::sync::domain::entity::{Entity, PerEntity};
use document_list_migrator::sync::domain::line_reader::BoxLineReader;
use document_list_migrator::sync::domain::source_version::SourceVersion;

use crate::vec_line_reader::lines;

pub type Padron = PerEntity<Vec<String>>;

pub fn padron(dni: &[&str], ruc: &[&str]) -> Padron {
	let owned = |rows: &[&str]| rows.iter().map(|row| (*row).to_owned()).collect();
	PerEntity { dni: owned(dni), ruc: owned(ruc) }
}

// Doble de la descarga de SUNAT: entrega el padrón del "día" configurado, ya ordenado. Su
// huella sale del contenido: publicar otro padrón cambia el ETag.
pub struct PadronSource {
	pub today: RefCell<Padron>,
	pub downloads: Cell<u32>,
	// Simula que el HEAD a SUNAT falla.
	pub version_unavailable: Cell<bool>,
	prepared: RefCell<HashMap<String, Padron>>,
}

impl PadronSource {
	pub fn new(today: Padron) -> Self {
		Self { today: RefCell::new(today), downloads: Cell::new(0), version_unavailable: Cell::new(false), prepared: RefCell::default() }
	}

	pub fn publish(&self, padron: Padron) {
		*self.today.borrow_mut() = padron;
	}

	pub fn rows_of(&self, snapshot_id: &str) -> Padron {
		self.prepared.borrow().get(snapshot_id).cloned().unwrap_or_else(|| panic!("snapshot {snapshot_id} no fue preparado"))
	}
}

impl SnapshotSource for PadronSource {
	fn current_version(&self) -> impl Future<Output = SourceVersion> {
		if self.version_unavailable.get() {
			return ready(SourceVersion::Unknown);
		}
		let mut hasher = DefaultHasher::new();
		let today = self.today.borrow();
		(&today.dni, &today.ruc).hash(&mut hasher);
		ready(SourceVersion::Known(format!("{:x}", hasher.finish())))
	}

	fn prepare(&self, id: &str) -> impl Future<Output = anyhow::Result<PreparedSnapshot>> {
		self.downloads.set(self.downloads.get() + 1);
		let mut padron = self.today.borrow().clone();
		padron.dni.sort();
		padron.ruc.sort();
		let rows = PerEntity { dni: padron.dni.len() as u64, ruc: padron.ruc.len() as u64 };
		self.prepared.borrow_mut().insert(id.to_owned(), padron);
		ready(Ok(PreparedSnapshot {
			id: id.to_owned(),
			files: PerEntity { dni: PathBuf::from(format!("{id}/dni.tsv")), ruc: PathBuf::from(format!("{id}/ruc.tsv")) },
			rows,
			parse_rejects: PerEntity::default(),
		}))
	}

	fn read(&self, snapshot: &PreparedSnapshot, entity: Entity) -> anyhow::Result<BoxLineReader> {
		Ok(lines(self.rows_of(&snapshot.id).get(entity)))
	}
}
