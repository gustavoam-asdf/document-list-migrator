use std::collections::{HashMap, HashSet};

use anyhow::{Context, bail};
use chrono::{DateTime, Utc};
use deadpool_postgres::{Pool, Transaction};

use crate::sync::application::sync_state_repository::SyncStateRepository;
use crate::sync::domain::entity::{DeltaStream, Entity};
use crate::sync::domain::sync_state::{Baseline, SyncState, SyncTarget};

// Schema propio del migrador: Prisma (dueño del schema `public`) no lo ve ni lo migra.
const SCHEMA_DDL: &str = "
	SET LOCAL client_min_messages = warning;
	CREATE SCHEMA IF NOT EXISTS migrator;
	CREATE TABLE IF NOT EXISTS migrator.sync_state (
		id smallint PRIMARY KEY CHECK (id = 1),
		applied_snapshot_id text,
		target_snapshot_id text,
		target_baseline_snapshot_id text,
		target_started_at timestamptz,
		updated_at timestamptz NOT NULL DEFAULT now()
	);
	INSERT INTO migrator.sync_state (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
	CREATE TABLE IF NOT EXISTS migrator.sync_progress (
		stream text PRIMARY KEY,
		done bigint NOT NULL
	);
	CREATE TABLE IF NOT EXISTS migrator.sync_rejects (
		entity text NOT NULL,
		key text NOT NULL,
		line text NOT NULL,
		error text NOT NULL,
		created_at timestamptz NOT NULL DEFAULT now(),
		last_failed_at timestamptz NOT NULL DEFAULT now(),
		PRIMARY KEY (entity, key)
	);
";

pub struct PostgresSyncStateRepository {
	pool: Pool,
}

async fn reset_progress_rows(transaction: &Transaction<'_>) -> anyhow::Result<()> {
	transaction.execute("DELETE FROM migrator.sync_progress", &[]).await?;
	for stream in DeltaStream::ALL {
		transaction.execute("INSERT INTO migrator.sync_progress (stream, done) VALUES ($1, 0)", &[&stream.name()]).await?;
	}
	Ok(())
}

impl PostgresSyncStateRepository {
	#[must_use]
	pub fn new(pool: Pool) -> Self {
		Self { pool }
	}

	/// # Errors
	/// Falla si el DDL no se puede aplicar.
	pub async fn ensure_schema(&self) -> anyhow::Result<()> {
		let mut client = self.pool.get().await?;
		let transaction = client.transaction().await?;
		transaction.batch_execute(SCHEMA_DDL).await?;
		transaction.commit().await?;
		Ok(())
	}

	// Filas que siguen fallando (se reintentan en la próxima corrida).
	/// # Errors
	/// Falla si la consulta falla.
	pub async fn pending_rejects(&self) -> anyhow::Result<i64> {
		let client = self.pool.get().await?;
		Ok(client.query_one("SELECT count(*) AS count FROM migrator.sync_rejects", &[]).await?.try_get("count")?)
	}
}

impl SyncStateRepository for PostgresSyncStateRepository {
	async fn read(&self) -> anyhow::Result<SyncState> {
		let client = self.pool.get().await?;
		let row = client
			.query_opt(
				"SELECT applied_snapshot_id, target_snapshot_id, target_baseline_snapshot_id, target_started_at \
				FROM migrator.sync_state WHERE id = 1",
				&[],
			)
			.await?
			.context("migrator.sync_state sin fila: correr ensure_schema primero")?;
		let applied: Option<String> = row.try_get("applied_snapshot_id")?;
		let target: Option<String> = row.try_get("target_snapshot_id")?;
		let baseline_id: Option<String> = row.try_get("target_baseline_snapshot_id")?;
		let started_at: Option<DateTime<Utc>> = row.try_get("target_started_at")?;

		if let Some(snapshot_id) = target {
			let started_at = started_at.context("migrator.sync_state: objetivo sin target_started_at")?;
			let baseline = baseline_id.map_or(Baseline::Database, Baseline::Snapshot);
			return Ok(SyncState::Applying(SyncTarget { snapshot_id, baseline, started_at }));
		}
		Ok(applied.map_or(SyncState::Unknown, |applied_snapshot_id| SyncState::Idle { applied_snapshot_id }))
	}

	async fn begin_target(&self, snapshot_id: &str, baseline: &Baseline) -> anyhow::Result<SyncTarget> {
		let baseline_id = match baseline {
			Baseline::Snapshot(id) => Some(id.as_str()),
			Baseline::Database => None,
		};
		let mut client = self.pool.get().await?;
		let transaction = client.transaction().await?;
		let row = transaction
			.query_one(
				"UPDATE migrator.sync_state SET target_snapshot_id = $1, target_baseline_snapshot_id = $2, \
				target_started_at = now(), updated_at = now() WHERE id = 1 RETURNING target_started_at",
				&[&snapshot_id, &baseline_id],
			)
			.await
			.context("beginTarget: no se pudo fijar el objetivo")?;
		reset_progress_rows(&transaction).await?;
		transaction.commit().await?;
		Ok(SyncTarget { snapshot_id: snapshot_id.to_owned(), baseline: baseline.clone(), started_at: row.try_get("target_started_at")? })
	}

	async fn reset_progress(&self) -> anyhow::Result<()> {
		let mut client = self.pool.get().await?;
		let transaction = client.transaction().await?;
		reset_progress_rows(&transaction).await?;
		transaction.commit().await?;
		Ok(())
	}

	async fn progress(&self) -> anyhow::Result<HashMap<DeltaStream, u64>> {
		let client = self.pool.get().await?;
		let mut progress: HashMap<DeltaStream, u64> = DeltaStream::ALL.into_iter().map(|stream| (stream, 0)).collect();
		for row in client.query("SELECT stream, done FROM migrator.sync_progress", &[]).await? {
			let name: String = row.try_get("stream")?;
			let done: i64 = row.try_get("done")?;
			if let Some(stream) = DeltaStream::parse(&name) {
				progress.insert(stream, u64::try_from(done)?);
			}
		}
		Ok(progress)
	}

	async fn forced_keys(&self, entity: Entity) -> anyhow::Result<HashSet<Vec<u8>>> {
		let client = self.pool.get().await?;
		let rows = client
			.query(
				"SELECT r.key FROM migrator.sync_rejects r, migrator.sync_state s \
				WHERE s.id = 1 AND r.entity = $1 AND r.created_at < s.target_started_at",
				&[&entity.name()],
			)
			.await?;
		rows.iter().map(|row| Ok(row.try_get::<_, String>("key")?.into_bytes())).collect()
	}

	async fn complete(&self, target: &SyncTarget) -> anyhow::Result<()> {
		let mut client = self.pool.get().await?;
		let transaction = client.transaction().await?;
		// Rechazos que no volvieron a fallar en este objetivo ya quedaron resueltos.
		transaction
			.execute(
				"DELETE FROM migrator.sync_rejects r USING migrator.sync_state s WHERE s.id = 1 AND r.last_failed_at < s.target_started_at",
				&[],
			)
			.await?;
		let updated = transaction
			.execute(
				"UPDATE migrator.sync_state SET applied_snapshot_id = target_snapshot_id, target_snapshot_id = NULL, \
				target_baseline_snapshot_id = NULL, target_started_at = NULL, updated_at = now() \
				WHERE id = 1 AND target_snapshot_id = $1",
				&[&target.snapshot_id],
			)
			.await?;
		if updated != 1 {
			bail!("complete: el objetivo en la BD ya no es {}", target.snapshot_id);
		}
		transaction.execute("DELETE FROM migrator.sync_progress", &[]).await?;
		transaction.commit().await?;
		Ok(())
	}

	async fn mark_unknown(&self) -> anyhow::Result<()> {
		let mut client = self.pool.get().await?;
		let transaction = client.transaction().await?;
		transaction
			.execute(
				"UPDATE migrator.sync_state SET applied_snapshot_id = NULL, target_snapshot_id = NULL, \
				target_baseline_snapshot_id = NULL, target_started_at = NULL, updated_at = now() WHERE id = 1",
				&[],
			)
			.await?;
		transaction.execute("DELETE FROM migrator.sync_progress", &[]).await?;
		transaction.commit().await?;
		Ok(())
	}
}
