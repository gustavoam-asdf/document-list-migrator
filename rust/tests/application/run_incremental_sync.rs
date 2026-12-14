use std::cell::{Cell, RefCell};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use chrono::{DateTime, TimeZone, Utc};
use document_list_migrator::sync::application::resumable_batcher::StopReason;
use document_list_migrator::sync::application::run_incremental_sync::{SyncDeps, SyncOutcome, SyncResult, run_incremental_sync};
use document_list_migrator::sync::application::sync_interrupted::SyncInterrupted;
use document_list_migrator::sync::domain::entity::Entity;
use document_list_migrator::sync::domain::sync_state::{Baseline, SyncState};

use crate::in_memory_database::InMemoryDatabase;
use crate::in_memory_snapshot_store::InMemorySnapshotStore;
use crate::padron_source::{Padron, PadronSource, padron};

fn day_1() -> Padron {
	padron(&["00000001\tANA", "00000002\tLUIS", "00000003\tEVA"], &["20000000001\tALFA SAC\tACTIVO", "20000000002\tBETA SAC\tACTIVO"])
}

fn day_2() -> Padron {
	padron(
		&["00000001\tANA", "00000002\tLUIS ALBERTO", "00000004\tSOL"],
		&["20000000001\tALFA SAC\tACTIVO", "20000000003\tGAMMA SAC\tACTIVO"],
	)
}

// Un día más por corrida: cada snapshot tiene su propio id.
struct Harness<'a> {
	db: &'a InMemoryDatabase,
	source: &'a PadronSource,
	store: &'a InMemoryStore<'a>,
	day: Cell<u32>,
	warnings: RefCell<Vec<String>>,
}

type InMemoryStore<'a> = InMemorySnapshotStore<'a>;

impl<'a> Harness<'a> {
	fn new(db: &'a InMemoryDatabase, source: &'a PadronSource, store: &'a InMemoryStore<'a>) -> Self {
		Self { db, source, store, day: Cell::new(0), warnings: RefCell::default() }
	}

	fn now(&self) -> DateTime<Utc> {
		let day = self.day.get();
		self.day.set(day + 1);
		Utc.with_ymd_and_hms(2026, 11, 17, 0, 0, 0).unwrap() + chrono::Duration::days(i64::from(day))
	}

	async fn run_with(&self, force_database_baseline: bool, stop_reason: StopReason) -> anyhow::Result<SyncOutcome> {
		let now = || self.now();
		let warn = |component: &str, message: &str| self.warnings.borrow_mut().push(format!("{component}: {message}"));
		let deps = SyncDeps {
			source: self.source,
			store: self.store,
			state: self.db,
			applier: self.db,
			database_baseline: self.db,
			batch_size: 1,
			force_database_baseline,
			now: &now,
			stop_reason,
			log: &|_| {},
			warn: &warn,
		};
		run_incremental_sync(&deps).await
	}

	async fn run(&self) -> anyhow::Result<SyncOutcome> {
		self.run_with(false, Arc::new(|| None)).await
	}

	async fn run_applied(&self) -> SyncResult {
		match self.run().await.expect("la corrida debía terminar bien") {
			SyncOutcome::Applied(result) => result,
			SyncOutcome::Unchanged { .. } => panic!("se esperaba aplicar un snapshot y salió unchanged"),
		}
	}
}

fn assert_database_equals(db: &InMemoryDatabase, padron: &Padron) {
	for entity in Entity::ALL {
		let mut expected = padron.get(entity).clone();
		expected.sort();
		assert_eq!(db.rows(entity), expected, "{}", entity.name());
	}
}

#[tokio::test]
async fn primera_corrida_sobre_una_bd_ya_cargada_compara_contra_la_bd_y_solo_escribe_las_diferencias() {
	let db = InMemoryDatabase::with_rows(&day_1());
	let source = PadronSource::new(day_2());
	let store = InMemorySnapshotStore::new(&source);
	let harness = Harness::new(&db, &source, &store);

	let result = harness.run_applied().await;

	assert_eq!(result.baseline, Baseline::Database);
	assert_database_equals(&db, &day_2());
	// dni: 1 cambio + 1 alta + 1 baja; ruc: 1 alta + 1 baja
	assert_eq!(db.applied_items.get(), 5);
	assert_eq!(db.state(), SyncState::Idle { applied_snapshot_id: result.snapshot_id });
}

#[tokio::test]
async fn dia_siguiente_usa_el_snapshot_del_dia_anterior_y_no_vuelve_a_leer_la_bd() {
	let db = InMemoryDatabase::new();
	let source = PadronSource::new(day_1());
	let store = InMemorySnapshotStore::new(&source);
	let harness = Harness::new(&db, &source, &store);
	let first = harness.run_applied().await;
	let dumps_after_bootstrap = db.dumps.get();
	source.publish(day_2());

	let second = harness.run_applied().await;

	assert_eq!(second.baseline, Baseline::Snapshot(first.snapshot_id));
	assert_eq!(db.dumps.get(), dumps_after_bootstrap);
	assert_database_equals(&db, &day_2());
}

#[tokio::test]
async fn conserva_solo_el_snapshot_aplicado_y_el_anterior() {
	let db = InMemoryDatabase::new();
	let source = PadronSource::new(day_1());
	let store = InMemorySnapshotStore::new(&source);
	let harness = Harness::new(&db, &source, &store);
	let first = harness.run_applied().await;
	source.publish(day_2());
	let second = harness.run_applied().await;
	source.publish(day_1());

	let third = harness.run_applied().await;

	assert_eq!(store.ids(), [second.snapshot_id, third.snapshot_id]);
	assert!(!store.ids().contains(&first.snapshot_id));
}

#[tokio::test]
async fn si_la_corrida_se_corta_a_mitad_la_siguiente_retoma_sin_reaplicar_los_lotes_ya_confirmados() {
	let db = InMemoryDatabase::new();
	let source = PadronSource::new(day_1());
	let store = InMemorySnapshotStore::new(&source);
	let harness = Harness::new(&db, &source, &store);
	harness.run_applied().await;
	source.publish(day_2());
	let applied_before = db.applied_items.get();
	db.fail_on_batch.set(Some(applied_before + 3));

	let failed = harness.run().await;

	assert!(failed.unwrap_err().to_string().contains("connection terminated"));
	assert!(matches!(db.state(), SyncState::Applying(_)));

	db.fail_on_batch.set(None);
	harness.run().await.unwrap();

	assert_database_equals(&db, &day_2());
	// El delta día 1 → día 2 tiene 5 items: cada uno se aplicó exactamente una vez.
	assert_eq!(db.applied_items.get() - applied_before, 5);
}

#[tokio::test]
async fn una_senal_de_parada_corta_entre_lotes_y_deja_el_progreso_listo_para_retomar() {
	let db = InMemoryDatabase::new();
	let source = PadronSource::new(day_1());
	let store = InMemorySnapshotStore::new(&source);
	let harness = Harness::new(&db, &source, &store);
	harness.run_applied().await;
	source.publish(day_2());
	let batches = Arc::new(AtomicU32::new(0));
	let stop: StopReason = Arc::new(move || (batches.fetch_add(1, Ordering::SeqCst) >= 2).then(|| "SIGTERM".to_owned()));

	let interrupted = harness.run_with(false, stop).await;

	assert!(interrupted.unwrap_err().is::<SyncInterrupted>());
	harness.run().await.unwrap();
	assert_database_equals(&db, &day_2());
}

#[tokio::test]
async fn si_falla_el_borrado_de_snapshots_viejos_avisa_y_la_corrida_termina_bien() {
	let db = InMemoryDatabase::new();
	let source = PadronSource::new(day_1());
	let store = InMemorySnapshotStore::new(&source);
	store.prune_fails.set(true);
	let harness = Harness::new(&db, &source, &store);

	let result = harness.run_applied().await;

	assert_eq!(db.state(), SyncState::Idle { applied_snapshot_id: result.snapshot_id });
	assert_eq!(*harness.warnings.borrow(), ["s3-prune: no se pudieron borrar snapshots viejos: AccessDenied"]);
}

#[tokio::test]
async fn si_el_snapshot_aplicado_ya_no_esta_en_el_store_cae_al_volcado_de_la_bd_sin_perder_datos() {
	let db = InMemoryDatabase::new();
	let source = PadronSource::new(day_1());
	let store = InMemorySnapshotStore::new(&source);
	let harness = Harness::new(&db, &source, &store);
	let first = harness.run_applied().await;
	store.snapshots.borrow_mut().remove(&first.snapshot_id);
	source.publish(day_2());

	let result = harness.run_applied().await;

	assert_eq!(result.baseline, Baseline::Database);
	assert_database_equals(&db, &day_2());
}

#[tokio::test]
async fn si_sunat_no_publico_un_padron_nuevo_no_descarga_ni_escribe_en_la_bd() {
	let db = InMemoryDatabase::new();
	let source = PadronSource::new(day_1());
	let store = InMemorySnapshotStore::new(&source);
	let harness = Harness::new(&db, &source, &store);
	let first = harness.run_applied().await;
	let applied_before = db.applied_items.get();

	let outcome = harness.run().await.unwrap();

	assert_eq!(outcome, SyncOutcome::Unchanged { resumed_snapshot_id: None, applied_snapshot_id: first.snapshot_id.clone() });
	assert_eq!(source.downloads.get(), 1);
	assert_eq!(db.applied_items.get(), applied_before);
	assert_eq!(store.ids(), [first.snapshot_id]);
}

#[tokio::test]
async fn si_no_se_puede_leer_la_huella_del_padron_la_corrida_se_hace_completa() {
	let db = InMemoryDatabase::new();
	let source = PadronSource::new(day_1());
	let store = InMemorySnapshotStore::new(&source);
	let harness = Harness::new(&db, &source, &store);
	harness.run_applied().await;
	source.version_unavailable.set(true);

	let outcome = harness.run().await.unwrap();

	assert!(matches!(outcome, SyncOutcome::Applied(_)));
	assert_eq!(source.downloads.get(), 2);
}

#[tokio::test]
async fn forzar_el_baseline_contra_la_bd_reconcilia_aunque_el_padron_no_haya_cambiado() {
	let db = InMemoryDatabase::new();
	let source = PadronSource::new(day_1());
	let store = InMemorySnapshotStore::new(&source);
	let harness = Harness::new(&db, &source, &store);
	harness.run_applied().await;
	db.tables.borrow_mut().dni.remove("00000002");

	let outcome = harness.run_with(true, Arc::new(|| None)).await.unwrap();

	let SyncOutcome::Applied(result) = outcome else { panic!("se esperaba aplicar") };
	assert_eq!(result.baseline, Baseline::Database);
	assert_database_equals(&db, &day_1());
}

#[tokio::test]
async fn un_delta_a_medio_aplicar_se_termina_aunque_el_padron_no_haya_cambiado() {
	let db = InMemoryDatabase::new();
	let source = PadronSource::new(day_1());
	let store = InMemorySnapshotStore::new(&source);
	let harness = Harness::new(&db, &source, &store);
	harness.run_applied().await;
	source.publish(day_2());
	db.fail_on_batch.set(Some(db.applied_items.get() + 3));
	assert!(harness.run().await.is_err());
	db.fail_on_batch.set(None);
	let SyncState::Applying(pending) = db.state() else { panic!("se esperaba un delta a medio aplicar") };
	let interrupted = pending.snapshot_id;

	let outcome = harness.run().await.unwrap();

	assert_eq!(outcome, SyncOutcome::Unchanged { resumed_snapshot_id: Some(interrupted.clone()), applied_snapshot_id: interrupted });
	assert_database_equals(&db, &day_2());
}
