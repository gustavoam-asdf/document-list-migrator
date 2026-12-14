use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{Datelike, Utc, Weekday};
use deadpool_postgres::Pool;
use serde_json::json;

use document_list_migrator::config::Config;
use document_list_migrator::db::connect::create_pool;
use document_list_migrator::db::ping::{ping_db, verify_tables};
use document_list_migrator::net::http::http_client;
use document_list_migrator::redis_state::write_update_state;
use document_list_migrator::shared::log_event::{log_event, log_warning};
use document_list_migrator::shared::memory_sampler::start_memory_sampler;
use document_list_migrator::shared::rate_limiter::RateLimiter;
use document_list_migrator::shared::shutdown::{install_signal_handlers, shutdown_reason};
use document_list_migrator::sync::application::run_incremental_sync::{SyncDeps, SyncOutcome, run_incremental_sync};
use document_list_migrator::sync::application::sync_interrupted::SyncInterrupted;
use document_list_migrator::sync::domain::sync_state::Baseline;
use document_list_migrator::sync::infrastructure::acquire_sync_lock::acquire_sync_lock;
use document_list_migrator::sync::infrastructure::postgres_database_baseline::PostgresDatabaseBaseline;
use document_list_migrator::sync::infrastructure::postgres_delta_applier::PostgresDeltaApplier;
use document_list_migrator::sync::infrastructure::postgres_sync_state_repository::PostgresSyncStateRepository;
use document_list_migrator::sync::infrastructure::s3_snapshot_store::S3SnapshotStore;
use document_list_migrator::sync::infrastructure::sort_settings::SortSettings;
use document_list_migrator::sync::infrastructure::sunat_snapshot_source::SunatSnapshotSource;
use document_list_migrator::sync::infrastructure::verify_upsert_prerequisites::verify_upsert_prerequisites;
use document_list_migrator::ubigeo::{count_ubigeos, fetch_ubigeos, refresh_ubigeo_table};

enum Outcome {
	Locked,
	Done { sync: SyncOutcome, pending_rejects: i64 },
}

fn warn(component: &str, message: &str) {
	log_warning("error", component, message);
}

// Ubigeo se refresca desde INEI los domingos (UTC) o con la tabla vacía. Es un upsert: no
// bloquea lecturas. Best-effort: si INEI falla se sigue con lo que hay.
async fn refresh_ubigeo_if_due(pool: &Pool, force_refresh: bool) -> anyhow::Result<()> {
	let count = count_ubigeos(pool).await?;
	let is_sunday = Utc::now().weekday() == Weekday::Sun;
	if !is_sunday && count > 0 && !force_refresh {
		println!("[primary] Ubigeo left as-is ({count} rows, not Sunday)");
		return Ok(());
	}
	let reason = if count == 0 {
		"empty table (bootstrap)"
	} else if force_refresh {
		"forced"
	} else {
		"weekly refresh (Sunday)"
	};
	println!("[primary] refreshing Ubigeo from INEI: {reason}");
	let refreshed = async { refresh_ubigeo_table(pool, &fetch_ubigeos().await?).await }.await;
	if let Err(error) = refreshed {
		warn("ubigeo", &format!("refresh desde INEI falló, se sigue con la tabla actual: {error:#}"));
	}
	Ok(())
}

async fn remove_dir(path: &Path) {
	if let Err(error) = tokio::fs::remove_dir_all(path).await
		&& error.kind() != std::io::ErrorKind::NotFound
	{
		eprintln!("[main] no se pudo borrar {}: {error}", path.display());
	}
}

async fn synchronize(config: &Config, pool: &Pool, applier: &PostgresDeltaApplier) -> anyhow::Result<Outcome> {
	ping_db(pool).await?;
	verify_tables(pool, &["PersonaNatural", "PersonaJuridica"]).await?;

	let Some(lock) = acquire_sync_lock(&config.database).await? else {
		eprintln!("[main] otra corrida tiene el lock de sincronización: no hay nada que hacer");
		return Ok(Outcome::Locked);
	};

	let result = async {
		refresh_ubigeo_if_due(pool, config.ubigeo_force_refresh).await?;
		verify_upsert_prerequisites(pool).await?;
		let state = PostgresSyncStateRepository::new(pool.clone());
		state.ensure_schema().await?;

		let sort = Arc::new(SortSettings { buffer_bytes: config.sort_buffer_bytes });
		let source = SunatSnapshotSource {
			http: http_client()?,
			remote_zip_url: config.padron_url.clone(),
			work_dir: config.snapshot_work_dir(),
			rejects_dir: config.rejects_dir(),
			sort: Arc::clone(&sort),
		};
		let store = S3SnapshotStore::connect(&config.snapshot, config.snapshot_cache_dir()).await;
		let database_baseline = PostgresDatabaseBaseline {
			pool: pool.clone(),
			work_dir: config.baseline_work_dir(),
			page_blocks: config.baseline_page_blocks,
			limiter: Arc::new(RateLimiter::new(config.baseline_max_rows_per_sec)),
			sort,
		};
		let deps = SyncDeps {
			source: &source,
			store: &store,
			state: &state,
			applier,
			database_baseline: &database_baseline,
			batch_size: config.sync_batch_rows,
			force_database_baseline: config.force_database_baseline,
			now: &Utc::now,
			stop_reason: Arc::new(shutdown_reason),
			log: &|message| println!("{message}"),
			warn: &warn,
		};
		let sync = Box::pin(run_incremental_sync(&deps)).await?;

		// `lastUpdateAt` es la `fecha_actualizacion` del api: "verificado contra SUNAT al".
		// Sin publicación nueva igual se avanza: los datos siguen al día.
		write_update_state(&config.redis, Utc::now()).await?;

		remove_dir(&config.snapshot_work_dir()).await;
		remove_dir(&config.baseline_work_dir()).await;
		remove_dir(&config.snapshot_cache_dir()).await;

		Ok(Outcome::Done { sync, pending_rejects: state.pending_rejects().await? })
	}
	.await;

	if let Err(error) = lock.release().await {
		warn("lock", &format!("no se pudo liberar el lock: {error:#}"));
	}
	result
}

fn summarize(outcome: &Outcome, applier: &PostgresDeltaApplier, duration_sec: u64) {
	let summary = match outcome {
		Outcome::Locked => json!({ "event": "sync_summary", "status": "skipped", "reason": "locked", "durationSec": duration_sec }),
		Outcome::Done { sync: SyncOutcome::Unchanged { resumed_snapshot_id, applied_snapshot_id }, pending_rejects } => json!({
			"event": "sync_summary",
			"status": "skipped",
			"reason": "source-unchanged",
			"appliedSnapshotId": applied_snapshot_id,
			"resumedSnapshotId": resumed_snapshot_id,
			"pendingRejects": pending_rejects,
			"durationSec": duration_sec,
		}),
		Outcome::Done { sync: SyncOutcome::Applied(result), pending_rejects } => {
			let (dni, ruc) = (result.entities.dni.stats, result.entities.ruc.stats);
			json!({
				"event": "sync_summary",
				"status": "ok",
				"snapshotId": result.snapshot_id,
				"resumedSnapshotId": result.resumed_snapshot_id,
				"baseline": match result.baseline { Baseline::Snapshot(_) => "snapshot", Baseline::Database => "database" },
				"upserts": dni.upserts + ruc.upserts,
				"deletes": dni.deletes + ruc.deletes,
				"unchanged": dni.unchanged + ruc.unchanged,
				"rejected": applier.rejected_count(),
				"pendingRejects": pending_rejects,
				"parseRejects": result.parse_rejects.dni + result.parse_rejects.ruc,
				"durationSec": duration_sec,
				"dni": { "upserts": dni.upserts, "deletes": dni.deletes, "unchanged": dni.unchanged },
				"ruc": { "upserts": ruc.upserts, "deletes": ruc.deletes, "unchanged": ruc.unchanged },
			})
		}
	};
	log_event(&summary);
}

fn report_failure(error: &anyhow::Error, rejected: u64, duration_sec: u64) -> i32 {
	let interrupted = error.is::<SyncInterrupted>();
	if interrupted {
		eprintln!("[main] {error} — el progreso quedó guardado, la próxima corrida retoma");
	} else {
		eprintln!("[main] sync falló — la próxima corrida retoma desde el último lote confirmado: {error:?}");
	}
	log_event(&json!({
		"event": "sync_summary",
		"status": if interrupted { "interrupted" } else { "failed" },
		"error": format!("{error:#}"),
		"rejected": rejected,
		"durationSec": duration_sec,
	}));
	if interrupted { 130 } else { 1 }
}

async fn run(start: Instant) -> i32 {
	let config = match Config::from_env() {
		Ok(config) => config,
		Err(error) => return report_failure(&error, 0, start.elapsed().as_secs()),
	};
	if config.memory_sample_ms > 0 {
		start_memory_sampler(Duration::from_millis(config.memory_sample_ms));
	}
	let pool = match create_pool(&config.database) {
		Ok(pool) => pool,
		Err(error) => return report_failure(&error, 0, start.elapsed().as_secs()),
	};
	let applier = PostgresDeltaApplier::new(pool.clone(), Arc::new(RateLimiter::new(config.sync_max_rows_per_sec)));

	let code = match synchronize(&config, &pool, &applier).await {
		Ok(outcome) => {
			summarize(&outcome, &applier, start.elapsed().as_secs());
			0
		}
		Err(error) => report_failure(&error, applier.rejected_count(), start.elapsed().as_secs()),
	};
	println!("[main] closing pool and exiting");
	pool.close();
	code
}

#[tokio::main]
async fn main() {
	let start = Instant::now();
	println!("PID: {}", std::process::id());
	if let Err(error) = install_signal_handlers() {
		eprintln!("[main] no se pudieron instalar los manejadores de señales: {error}");
	}
	let code = run(start).await;
	std::process::exit(code);
}
