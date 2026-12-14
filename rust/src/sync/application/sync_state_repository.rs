use std::collections::{HashMap, HashSet};
use std::future::Future;

use crate::sync::domain::entity::{DeltaStream, Entity};
use crate::sync::domain::sync_state::{Baseline, SyncState, SyncTarget};

pub trait SyncStateRepository {
	fn read(&self) -> impl Future<Output = anyhow::Result<SyncState>>;
	// Fija el objetivo, reinicia el progreso a cero y sella `started_at` con el reloj de la BD
	// (el mismo con el que se fechan los rechazos).
	fn begin_target(&self, snapshot_id: &str, baseline: &Baseline) -> impl Future<Output = anyhow::Result<SyncTarget>>;
	fn reset_progress(&self) -> impl Future<Output = anyhow::Result<()>>;
	fn progress(&self) -> impl Future<Output = anyhow::Result<HashMap<DeltaStream, u64>>>;
	// Claves rechazadas antes de que empezara el objetivo actual: estable mientras dure.
	fn forced_keys(&self, entity: Entity) -> impl Future<Output = anyhow::Result<HashSet<Vec<u8>>>>;
	fn complete(&self, target: &SyncTarget) -> impl Future<Output = anyhow::Result<()>>;
	fn mark_unknown(&self) -> impl Future<Output = anyhow::Result<()>>;
}
