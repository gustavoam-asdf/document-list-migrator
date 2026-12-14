use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::ready;

use anyhow::{anyhow, bail};
use document_list_migrator::sync::application::snapshot_source::PreparedSnapshot;
use document_list_migrator::sync::application::snapshot_store::SnapshotStore;
use document_list_migrator::sync::domain::entity::Entity;
use document_list_migrator::sync::domain::line_reader::BoxLineReader;
use document_list_migrator::sync::domain::source_version::SourceVersion;

use crate::padron_source::{Padron, PadronSource};
use crate::vec_line_reader::lines;

pub struct InMemorySnapshotStore<'a> {
	pub snapshots: RefCell<BTreeMap<String, Padron>>,
	// Simula que S3 rechaza el borrado de snapshots viejos.
	pub prune_fails: Cell<bool>,
	versions: RefCell<HashMap<String, SourceVersion>>,
	source: &'a PadronSource,
}

impl<'a> InMemorySnapshotStore<'a> {
	pub fn new(source: &'a PadronSource) -> Self {
		Self { snapshots: RefCell::default(), prune_fails: Cell::new(false), versions: RefCell::default(), source }
	}

	pub fn ids(&self) -> Vec<String> {
		self.snapshots.borrow().keys().cloned().collect()
	}
}

impl InMemorySnapshotStore<'_> {
	fn read_now(&self, id: &str, entity: Entity) -> anyhow::Result<BoxLineReader> {
		let snapshots = self.snapshots.borrow();
		let snapshot = snapshots.get(id).ok_or_else(|| anyhow!("snapshot {id} no existe"))?;
		Ok(lines(snapshot.get(entity)))
	}

	fn version_of(&self, id: &str) -> SourceVersion {
		if !self.snapshots.borrow().contains_key(id) {
			return SourceVersion::Unknown;
		}
		self.versions.borrow().get(id).cloned().unwrap_or(SourceVersion::Unknown)
	}

	fn prune_now(&self, keep: &HashSet<String>) -> anyhow::Result<()> {
		if self.prune_fails.get() {
			bail!("AccessDenied");
		}
		self.snapshots.borrow_mut().retain(|id, _| keep.contains(id));
		Ok(())
	}
}

impl SnapshotStore for InMemorySnapshotStore<'_> {
	fn exists(&self, id: &str) -> impl Future<Output = anyhow::Result<bool>> {
		ready(Ok(self.snapshots.borrow().contains_key(id)))
	}

	fn read(&self, id: &str, entity: Entity) -> impl Future<Output = anyhow::Result<BoxLineReader>> {
		ready(self.read_now(id, entity))
	}

	fn save(&self, snapshot: &PreparedSnapshot, source_version: &SourceVersion) -> impl Future<Output = anyhow::Result<()>> {
		self.snapshots.borrow_mut().insert(snapshot.id.clone(), self.source.rows_of(&snapshot.id));
		self.versions.borrow_mut().insert(snapshot.id.clone(), source_version.clone());
		ready(Ok(()))
	}

	fn source_version(&self, id: &str) -> impl Future<Output = anyhow::Result<SourceVersion>> {
		ready(Ok(self.version_of(id)))
	}

	fn prune_except(&self, keep: &HashSet<String>) -> impl Future<Output = anyhow::Result<()>> {
		ready(self.prune_now(keep))
	}
}
