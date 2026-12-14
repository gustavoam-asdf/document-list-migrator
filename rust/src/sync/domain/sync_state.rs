use chrono::{DateTime, Utc};

// Contra qué se calcula el delta: el snapshot del último día aplicado (S3) o, como
// último recurso, un volcado de lo que hoy tiene la BD (solo lectura, sin downtime).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Baseline {
	Snapshot(String),
	Database,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncTarget {
	pub snapshot_id: String,
	pub baseline: Baseline,
	pub started_at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyncState {
	// Nunca se aplicó un snapshot, o el estado de la BD dejó de ser conocido.
	Unknown,
	Idle { applied_snapshot_id: String },
	// Hay un delta a medio aplicar: se retoma antes de cualquier otra cosa.
	Applying(SyncTarget),
}

// Ordenable lexicográficamente: el más nuevo es el mayor. Mismo formato que el migrador
// en TypeScript (los ids conviven en S3 y en migrator.sync_state).
#[must_use]
pub fn snapshot_id_for(date: DateTime<Utc>) -> String {
	date.format("%Y%m%dT%H%M%SZ").to_string()
}
