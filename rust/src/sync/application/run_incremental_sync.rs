use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};

use anyhow::{Context, anyhow};
use chrono::{DateTime, Utc};
use tokio::sync::mpsc;

use crate::sync::application::database_baseline::DatabaseBaseline;
use crate::sync::application::delta_applier::DeltaApplier;
use crate::sync::application::resumable_batcher::{ResumableBatcher, StopReason};
use crate::sync::application::snapshot_source::{PreparedSnapshot, SnapshotSource};
use crate::sync::application::snapshot_store::SnapshotStore;
use crate::sync::application::sync_interrupted::SyncInterrupted;
use crate::sync::application::sync_state_repository::SyncStateRepository;
use crate::sync::domain::diff_sorted_snapshots::{DiffError, DiffStats, diff_sorted_snapshots};
use crate::sync::domain::entity::{DeltaOp, DeltaStream, Entity, PerEntity};
use crate::sync::domain::line_reader::BoxLineReader;
use crate::sync::domain::source_version::{SourceVersion, is_same_publication};
use crate::sync::domain::sync_state::{Baseline, SyncState, SyncTarget, snapshot_id_for};

pub struct SyncDeps<'a, Source, Store, State, Applier, Dump> {
	pub source: &'a Source,
	pub store: &'a Store,
	pub state: &'a State,
	pub applier: &'a Applier,
	pub database_baseline: &'a Dump,
	pub batch_size: usize,
	pub force_database_baseline: bool,
	pub now: &'a dyn Fn() -> DateTime<Utc>,
	pub stop_reason: StopReason,
	pub log: &'a dyn Fn(&str),
	// Fallo no fatal: la corrida sigue y termina con 0.
	pub warn: &'a dyn Fn(&str, &str),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EntityResult {
	pub stats: DiffStats,
	pub skipped: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyncResult {
	pub resumed_snapshot_id: Option<String>,
	pub snapshot_id: String,
	pub baseline: Baseline,
	pub entities: PerEntity<EntityResult>,
	pub parse_rejects: PerEntity<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyncOutcome {
	Applied(SyncResult),
	// SUNAT no publicó un padrón nuevo desde el snapshot aplicado: no se descarga nada.
	Unchanged { resumed_snapshot_id: Option<String>, applied_snapshot_id: String },
}

enum NextSnapshot<'a> {
	Prepared(&'a PreparedSnapshot),
	Stored(&'a str),
}

struct Batch {
	stream: DeltaStream,
	items: Vec<Vec<u8>>,
}

/// # Errors
/// Falla si falla cualquier puerto; el progreso confirmado queda para la próxima corrida.
pub async fn run_incremental_sync<Source, Store, State, Applier, Dump>(
	deps: &SyncDeps<'_, Source, Store, State, Applier, Dump>,
) -> anyhow::Result<SyncOutcome>
where
	Source: SnapshotSource,
	Store: SnapshotStore,
	State: SyncStateRepository,
	Applier: DeltaApplier,
	Dump: DatabaseBaseline,
{
	let resumed_snapshot_id = match deps.state.read().await? {
		SyncState::Applying(target) => resume(deps, target).await?,
		_ => None,
	};

	// Leída antes de descargar. Si SUNAT publica justo entre esta lectura y la descarga,
	// el snapshot queda con la huella anterior y la próxima corrida lo repite (delta vacío).
	let source_version = deps.source.current_version().await;
	if let Some(applied_snapshot_id) = applied_from_same_publication(deps, &source_version).await? {
		(deps.log)(&format!("[sync] el padrón no cambió desde {applied_snapshot_id}: nada que hacer"));
		return Ok(SyncOutcome::Unchanged { resumed_snapshot_id, applied_snapshot_id });
	}

	let snapshot_id = snapshot_id_for((deps.now)());
	let prepared = deps.source.prepare(&snapshot_id).await?;
	deps.store.save(&prepared, &source_version).await?;
	(deps.log)(&format!("[sync] snapshot {snapshot_id} guardado (dni={} ruc={})", prepared.rows.dni, prepared.rows.ruc));

	let baseline = choose_baseline(deps, deps.state.read().await?).await?;
	let target = deps.state.begin_target(&snapshot_id, &baseline).await?;
	(deps.log)(&format!("[sync] aplicando {snapshot_id} contra {}", describe_baseline(&baseline)));

	let entities = apply_target(deps, &target, &NextSnapshot::Prepared(&prepared)).await?;
	deps.state.complete(&target).await?;
	prune(deps, &target).await;

	Ok(SyncOutcome::Applied(SyncResult { resumed_snapshot_id, snapshot_id, baseline, entities, parse_rejects: prepared.parse_rejects }))
}

async fn applied_from_same_publication<Source, Store, State, Applier, Dump>(
	deps: &SyncDeps<'_, Source, Store, State, Applier, Dump>,
	current: &SourceVersion,
) -> anyhow::Result<Option<String>>
where
	Store: SnapshotStore,
	State: SyncStateRepository,
{
	if deps.force_database_baseline || *current == SourceVersion::Unknown {
		return Ok(None);
	}
	let SyncState::Idle { applied_snapshot_id } = deps.state.read().await? else {
		return Ok(None);
	};
	let applied = deps.store.source_version(&applied_snapshot_id).await?;
	Ok(is_same_publication(current, &applied).then_some(applied_snapshot_id))
}

async fn resume<Source, Store, State, Applier, Dump>(
	deps: &SyncDeps<'_, Source, Store, State, Applier, Dump>,
	target: SyncTarget,
) -> anyhow::Result<Option<String>>
where
	Source: SnapshotSource,
	Store: SnapshotStore,
	State: SyncStateRepository,
	Applier: DeltaApplier,
	Dump: DatabaseBaseline,
{
	if !deps.store.exists(&target.snapshot_id).await? {
		(deps.log)(&format!("[sync] el snapshot {} a medio aplicar ya no está en el store: estado desconocido", target.snapshot_id));
		deps.state.mark_unknown().await?;
		return Ok(None);
	}

	let effective = match &target.baseline {
		Baseline::Snapshot(baseline_id) if !deps.store.exists(baseline_id).await? => {
			(deps.log)(&format!("[sync] falta el baseline {baseline_id}: se retoma contra la BD"));
			deps.state.begin_target(&target.snapshot_id, &Baseline::Database).await?
		}
		Baseline::Database => {
			// El volcado refleja lo ya aplicado: el progreso anterior no sirve para saltar.
			deps.state.reset_progress().await?;
			target
		}
		Baseline::Snapshot(_) => target,
	};

	(deps.log)(&format!("[sync] retomando {} contra {}", effective.snapshot_id, describe_baseline(&effective.baseline)));
	apply_target(deps, &effective, &NextSnapshot::Stored(&effective.snapshot_id)).await?;
	deps.state.complete(&effective).await?;
	Ok(Some(effective.snapshot_id))
}

async fn choose_baseline<Source, Store, State, Applier, Dump>(
	deps: &SyncDeps<'_, Source, Store, State, Applier, Dump>,
	state: SyncState,
) -> anyhow::Result<Baseline>
where
	Store: SnapshotStore,
{
	if deps.force_database_baseline {
		(deps.log)("[sync] baseline contra la BD forzado por configuración");
		return Ok(Baseline::Database);
	}
	let SyncState::Idle { applied_snapshot_id } = state else {
		(deps.log)("[sync] sin snapshot aplicado conocido: baseline contra la BD");
		return Ok(Baseline::Database);
	};
	if !deps.store.exists(&applied_snapshot_id).await? {
		(deps.log)(&format!("[sync] el snapshot aplicado {applied_snapshot_id} no está en el store: baseline contra la BD"));
		return Ok(Baseline::Database);
	}
	Ok(Baseline::Snapshot(applied_snapshot_id))
}

async fn apply_target<Source, Store, State, Applier, Dump>(
	deps: &SyncDeps<'_, Source, Store, State, Applier, Dump>,
	target: &SyncTarget,
	next: &NextSnapshot<'_>,
) -> anyhow::Result<PerEntity<EntityResult>>
where
	Source: SnapshotSource,
	Store: SnapshotStore,
	State: SyncStateRepository,
	Applier: DeltaApplier,
	Dump: DatabaseBaseline,
{
	let progress = deps.state.progress().await?;
	let failed_entity: Arc<Mutex<Option<Entity>>> = Arc::new(Mutex::new(None));
	let stop_reason: StopReason = {
		let failed_entity = Arc::clone(&failed_entity);
		let external = Arc::clone(&deps.stop_reason);
		Arc::new(move || match *failed_entity.lock().unwrap_or_else(PoisonError::into_inner) {
			Some(entity) => Some(format!("falló {}", entity.name())),
			None => external(),
		})
	};

	let run = |entity: Entity| {
		let stop_reason = Arc::clone(&stop_reason);
		let failed_entity = Arc::clone(&failed_entity);
		let progress = &progress;
		async move {
			let result = async {
				let next_reader = match next {
					NextSnapshot::Prepared(prepared) => deps.source.read(prepared, entity)?,
					NextSnapshot::Stored(id) => deps.store.read(id, entity).await?,
				};
				apply_entity(deps, target, entity, next_reader, progress, stop_reason).await
			}
			.await;
			if result.is_err() {
				failed_entity.lock().unwrap_or_else(PoisonError::into_inner).get_or_insert(entity);
			}
			result
		}
	};

	let (dni, ruc) = tokio::join!(run(Entity::Dni), run(Entity::Ruc));
	match (dni, ruc) {
		(Ok(dni), Ok(ruc)) => Ok(PerEntity { dni, ruc }),
		(Err(error), Ok(_)) | (Ok(_), Err(error)) => Err(error),
		(Err(first), Err(second)) => Err(if first.is::<SyncInterrupted>() { second } else { first }),
	}
}

async fn apply_entity<Source, Store, State, Applier, Dump>(
	deps: &SyncDeps<'_, Source, Store, State, Applier, Dump>,
	target: &SyncTarget,
	entity: Entity,
	next: BoxLineReader,
	progress: &HashMap<DeltaStream, u64>,
	stop_reason: StopReason,
) -> anyhow::Result<EntityResult>
where
	Store: SnapshotStore,
	State: SyncStateRepository,
	Applier: DeltaApplier,
	Dump: DatabaseBaseline,
{
	let base = match &target.baseline {
		Baseline::Snapshot(id) => deps.store.read(id, entity).await?,
		Baseline::Database => deps.database_baseline.dump(entity).await?,
	};
	// Contra un volcado de la BD los rechazos previos ya aparecen como diferencia.
	let forced = match target.baseline {
		Baseline::Snapshot(_) => deps.state.forced_keys(entity).await?,
		Baseline::Database => HashSet::new(),
	};
	let forced_count = forced.len();

	let upsert_stream = DeltaStream::new(entity, DeltaOp::Upsert);
	let delete_stream = DeltaStream::new(entity, DeltaOp::Delete);
	let mut totals: HashMap<DeltaStream, u64> =
		[upsert_stream, delete_stream].into_iter().map(|stream| (stream, progress.get(&stream).copied().unwrap_or(0))).collect();
	let already_applied = (totals[&upsert_stream], totals[&delete_stream]);
	let batch_size = deps.batch_size;

	// El diff (CPU) corre en un hilo propio y entrega lotes por un canal de capacidad 1:
	// va como mucho un lote por delante de la BD, igual que el `await` de cada flush.
	let (sender, mut receiver) = mpsc::channel::<Batch>(1);
	let diff = tokio::task::spawn_blocking(move || -> anyhow::Result<(DiffStats, u64)> {
		let (mut base, mut next) = (base, next);
		let send = |stream: DeltaStream, items: Vec<Vec<u8>>| {
			sender.blocking_send(Batch { stream, items }).map_err(|_| anyhow!("el aplicador de lotes se detuvo"))
		};
		let mut upserts = ResumableBatcher::new(upsert_stream, already_applied.0, batch_size, Arc::clone(&stop_reason), send);
		let mut deletes = ResumableBatcher::new(delete_stream, already_applied.1, batch_size, stop_reason, send);
		let stats = diff_sorted_snapshots(base.as_mut(), next.as_mut(), &forced, |line| upserts.push(line), |key| deletes.push(key))
			.map_err(|error| match error {
				DiffError::Sink(inner) => inner,
				other => other.into(),
			})?;
		upserts.flush()?;
		deletes.flush()?;
		Ok((stats, upserts.skipped() + deletes.skipped()))
	});

	let mut apply_error = None;
	while let Some(batch) = receiver.recv().await {
		let size = batch.items.len() as u64;
		if let Err(error) = deps.applier.apply(batch.stream, batch.items).await {
			apply_error = Some(error);
			break;
		}
		let total = totals.entry(batch.stream).or_default();
		*total += size;
		(deps.log)(&format!("[sync] {} +{size} (total {total})", batch.stream.name()));
	}
	drop(receiver);
	let diffed = diff.await.context("el hilo del diff terminó con pánico")?;
	if let Some(error) = apply_error {
		return Err(error);
	}
	let (stats, skipped) = diffed?;

	(deps.log)(&format!(
		"[sync] {} listo | upserts={} deletes={} sin cambio={} | retomados={skipped} forzados={forced_count} | duplicados base={} nuevo={}",
		entity.name(),
		stats.upserts,
		stats.deletes,
		stats.unchanged,
		stats.base_duplicates,
		stats.next_duplicates,
	));
	Ok(EntityResult { stats, skipped })
}

async fn prune<Source, Store, State, Applier, Dump>(deps: &SyncDeps<'_, Source, Store, State, Applier, Dump>, target: &SyncTarget)
where
	Store: SnapshotStore,
{
	let mut keep = HashSet::from([target.snapshot_id.clone()]);
	if let Baseline::Snapshot(baseline_id) = &target.baseline {
		keep.insert(baseline_id.clone());
	}
	if let Err(error) = deps.store.prune_except(&keep).await {
		(deps.warn)("s3-prune", &format!("no se pudieron borrar snapshots viejos: {error:#}"));
	}
}

fn describe_baseline(baseline: &Baseline) -> String {
	match baseline {
		Baseline::Snapshot(id) => format!("snapshot {id}"),
		Baseline::Database => "volcado de la BD".to_owned(),
	}
}
