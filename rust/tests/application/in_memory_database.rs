use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::ready;

use anyhow::bail;
use chrono::{DateTime, Utc};
use document_list_migrator::sync::application::database_baseline::DatabaseBaseline;
use document_list_migrator::sync::application::delta_applier::DeltaApplier;
use document_list_migrator::sync::application::sync_state_repository::SyncStateRepository;
use document_list_migrator::sync::domain::entity::{DeltaOp, DeltaStream, Entity, PerEntity};
use document_list_migrator::sync::domain::line_reader::BoxLineReader;
use document_list_migrator::sync::domain::row_key::row_key;
use document_list_migrator::sync::domain::sync_state::{Baseline, SyncState, SyncTarget};

use crate::padron_source::Padron;
use crate::vec_line_reader::lines;

fn empty_progress() -> HashMap<DeltaStream, u64> {
	DeltaStream::ALL.into_iter().map(|stream| (stream, 0)).collect()
}

// Doble de la BD: tablas, estado de sync y progreso, con commit atómico por lote.
pub struct InMemoryDatabase {
	pub tables: RefCell<PerEntity<BTreeMap<String, String>>>,
	pub state: RefCell<SyncState>,
	pub applied_items: Cell<u64>,
	pub dumps: Cell<u32>,
	// Simula un corte de conexión al llegar a este número de lote (1-based).
	pub fail_on_batch: Cell<Option<u64>>,
	progress: RefCell<HashMap<DeltaStream, u64>>,
	batches: Cell<u64>,
	clock: Cell<i64>,
}

impl InMemoryDatabase {
	pub fn new() -> Self {
		Self {
			tables: RefCell::default(),
			state: RefCell::new(SyncState::Unknown),
			applied_items: Cell::new(0),
			dumps: Cell::new(0),
			fail_on_batch: Cell::new(None),
			progress: RefCell::new(empty_progress()),
			batches: Cell::new(0),
			clock: Cell::new(0),
		}
	}

	pub fn with_rows(rows: &Padron) -> Self {
		let db = Self::new();
		for entity in Entity::ALL {
			let mut tables = db.tables.borrow_mut();
			let table = table_mut(&mut tables, entity);
			for line in rows.get(entity) {
				table.insert(key_of(line), line.clone());
			}
		}
		db
	}

	pub fn rows(&self, entity: Entity) -> Vec<String> {
		self.tables.borrow().get(entity).values().cloned().collect()
	}

	pub fn state(&self) -> SyncState {
		self.state.borrow().clone()
	}
}

fn key_of(line: &str) -> String {
	String::from_utf8_lossy(row_key(line.as_bytes())).into_owned()
}

fn table_mut(tables: &mut PerEntity<BTreeMap<String, String>>, entity: Entity) -> &mut BTreeMap<String, String> {
	match entity {
		Entity::Dni => &mut tables.dni,
		Entity::Ruc => &mut tables.ruc,
	}
}

impl InMemoryDatabase {
	fn apply_batch(&self, stream: DeltaStream, items: &[Vec<u8>]) -> anyhow::Result<()> {
		self.batches.set(self.batches.get() + 1);
		if self.fail_on_batch.get() == Some(self.batches.get()) {
			bail!("connection terminated");
		}
		let mut tables = self.tables.borrow_mut();
		let table = table_mut(&mut tables, stream.entity);
		for item in items {
			let item = String::from_utf8(item.clone())?;
			match stream.op {
				DeltaOp::Upsert => table.insert(key_of(&item), item),
				DeltaOp::Delete => table.remove(&item),
			};
		}
		*self.progress.borrow_mut().entry(stream).or_default() += items.len() as u64;
		self.applied_items.set(self.applied_items.get() + items.len() as u64);
		Ok(())
	}
}

impl SyncStateRepository for InMemoryDatabase {
	fn read(&self) -> impl Future<Output = anyhow::Result<SyncState>> {
		ready(Ok(self.state()))
	}

	fn begin_target(&self, snapshot_id: &str, baseline: &Baseline) -> impl Future<Output = anyhow::Result<SyncTarget>> {
		self.clock.set(self.clock.get() + 1);
		let target = SyncTarget {
			snapshot_id: snapshot_id.to_owned(),
			baseline: baseline.clone(),
			started_at: DateTime::<Utc>::from_timestamp_millis(self.clock.get()).unwrap_or_default(),
		};
		*self.state.borrow_mut() = SyncState::Applying(target.clone());
		*self.progress.borrow_mut() = empty_progress();
		ready(Ok(target))
	}

	fn reset_progress(&self) -> impl Future<Output = anyhow::Result<()>> {
		*self.progress.borrow_mut() = empty_progress();
		ready(Ok(()))
	}

	fn progress(&self) -> impl Future<Output = anyhow::Result<HashMap<DeltaStream, u64>>> {
		ready(Ok(self.progress.borrow().clone()))
	}

	fn forced_keys(&self, _entity: Entity) -> impl Future<Output = anyhow::Result<HashSet<Vec<u8>>>> {
		ready(Ok(HashSet::new()))
	}

	fn complete(&self, target: &SyncTarget) -> impl Future<Output = anyhow::Result<()>> {
		*self.state.borrow_mut() = SyncState::Idle { applied_snapshot_id: target.snapshot_id.clone() };
		*self.progress.borrow_mut() = empty_progress();
		ready(Ok(()))
	}

	fn mark_unknown(&self) -> impl Future<Output = anyhow::Result<()>> {
		*self.state.borrow_mut() = SyncState::Unknown;
		ready(Ok(()))
	}
}

impl DeltaApplier for InMemoryDatabase {
	fn apply(&self, stream: DeltaStream, items: Vec<Vec<u8>>) -> impl Future<Output = anyhow::Result<()>> {
		ready(self.apply_batch(stream, &items))
	}
}

impl DatabaseBaseline for InMemoryDatabase {
	fn dump(&self, entity: Entity) -> impl Future<Output = anyhow::Result<BoxLineReader>> {
		self.dumps.set(self.dumps.get() + 1);
		ready(Ok(lines(&self.rows(entity))))
	}
}
