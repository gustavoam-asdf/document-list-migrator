use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use deadpool_postgres::Pool;
use futures_util::SinkExt;

use crate::db::pg_error::{describe_pg_error, is_connection_error, sql_state};
use crate::shared::rate_limiter::RateLimiter;
use crate::sync::application::delta_applier::DeltaApplier;
use crate::sync::domain::entity::{DeltaOp, DeltaStream, Entity};
use crate::sync::domain::row_key::row_key;
use crate::sync::infrastructure::persona_tables::{persona_table, quote};

const MAX_ATTEMPTS: u32 = 5;
const RETRY_BASE_DELAY: Duration = Duration::from_secs(1);
// Seguro: si se pierde el commit, se pierde junto con su progreso y se reaplica.
const TRANSACTION_SETTINGS: &str =
	"SET LOCAL synchronous_commit = off; SET LOCAL client_min_messages = warning; SET LOCAL lock_timeout = '30s'";
// 55P03 lock_not_available, 40001 serialization_failure, 40P01 deadlock_detected.
const TRANSIENT_CODES: [&str; 3] = ["55P03", "40001", "40P01"];

struct Statements {
	create_temp: String,
	copy: String,
	apply: String,
}

fn statements(entity: Entity, op: DeltaOp) -> Statements {
	let spec = persona_table(entity);
	let table = quote(spec.table);
	let key = quote(spec.key);
	match op {
		DeltaOp::Upsert => {
			let temp = format!("_sync_rows_{}", entity.name());
			let columns = spec.columns.iter().map(|c| quote(c)).collect::<Vec<_>>().join(", ");
			let typed = spec.columns.iter().map(|c| format!("{} text", quote(c))).collect::<Vec<_>>().join(", ");
			let non_key: Vec<String> = spec.columns.iter().filter(|c| **c != spec.key).map(|c| quote(c)).collect();
			let set = non_key.iter().map(|c| format!("{c} = EXCLUDED.{c}")).collect::<Vec<_>>().join(", ");
			let current = non_key.iter().map(|c| format!("t.{c}")).collect::<Vec<_>>().join(", ");
			let incoming = non_key.iter().map(|c| format!("EXCLUDED.{c}")).collect::<Vec<_>>().join(", ");
			Statements {
				create_temp: format!("CREATE TEMP TABLE IF NOT EXISTS {temp} ({typed}) ON COMMIT DELETE ROWS"),
				copy: format!("COPY {temp} ({columns}) FROM STDIN"),
				// El WHERE evita reescribir (y generar WAL de) filas que no cambiaron.
				apply: format!(
					"INSERT INTO {table} AS t ({columns}) SELECT {columns} FROM {temp} \
					ON CONFLICT ({key}) DO UPDATE SET {set}, \"updatedAt\" = CURRENT_TIMESTAMP \
					WHERE ({current}) IS DISTINCT FROM ({incoming})"
				),
			}
		}
		DeltaOp::Delete => {
			let temp = format!("_sync_keys_{}", entity.name());
			Statements {
				create_temp: format!("CREATE TEMP TABLE IF NOT EXISTS {temp} (key text) ON COMMIT DELETE ROWS"),
				copy: format!("COPY {temp} (key) FROM STDIN"),
				apply: format!("DELETE FROM {table} t USING {temp} k WHERE t.{key} = k.key"),
			}
		}
	}
}

fn is_transient(error: &anyhow::Error) -> bool {
	is_connection_error(error) || sql_state(error).is_some_and(|code| TRANSIENT_CODES.contains(&code.as_str()))
}

// Clase 22 (data_exception, p. ej. valor demasiado largo) y 23 (integridad).
fn is_data_error(error: &anyhow::Error) -> bool {
	sql_state(error).is_some_and(|code| code.starts_with("22") || code.starts_with("23"))
}

// Cada lote es una transacción corta (solo locks de fila, sin DDL) que además suma su
// tamaño al progreso: un corte en cualquier punto deja datos y progreso coherentes.
pub struct PostgresDeltaApplier {
	pool: Pool,
	// Acota las filas escritas por segundo (WAL, I/O) para dejar margen a las lecturas del
	// api. Compartido por dni y ruc: el tope es del total.
	limiter: Arc<RateLimiter>,
	rejected: AtomicU64,
}

impl PostgresDeltaApplier {
	pub fn new(pool: Pool, limiter: Arc<RateLimiter>) -> Self {
		Self { pool, limiter, rejected: AtomicU64::new(0) }
	}

	// Filas apartadas a migrator.sync_rejects en esta corrida.
	pub fn rejected_count(&self) -> u64 {
		self.rejected.load(Ordering::Relaxed)
	}

	async fn commit_batch(&self, stream: DeltaStream, items: &[Vec<u8>]) -> anyhow::Result<()> {
		let statements = statements(stream.entity, stream.op);
		let mut payload = Vec::with_capacity(items.iter().map(|item| item.len() + 1).sum());
		for item in items {
			payload.extend_from_slice(item);
			payload.push(b'\n');
		}

		let mut client = self.pool.get().await?;
		let transaction = client.transaction().await?;
		transaction.batch_execute(TRANSACTION_SETTINGS).await?;
		transaction.batch_execute(&statements.create_temp).await?;
		let sink = transaction.copy_in::<_, Bytes>(&statements.copy).await?;
		let mut sink = std::pin::pin!(sink);
		sink.send(Bytes::from(payload)).await?;
		sink.as_mut().finish().await?;
		transaction.batch_execute(&statements.apply).await?;
		transaction
			.execute(
				"UPDATE migrator.sync_progress SET done = done + $1::bigint WHERE stream = $2",
				&[&i64::try_from(items.len())?, &stream.name()],
			)
			.await?;
		transaction.commit().await?;
		Ok(())
	}

	async fn commit_reject(&self, stream: DeltaStream, line: &[u8], cause: &anyhow::Error) -> anyhow::Result<()> {
		let error = describe_pg_error(cause);
		let key = String::from_utf8_lossy(row_key(line)).into_owned();
		let line = String::from_utf8_lossy(line).into_owned();
		eprintln!("[sync] {} fila rechazada key={key} | {error}", stream.name());
		let mut client = self.pool.get().await?;
		let transaction = client.transaction().await?;
		transaction
			.execute(
				"INSERT INTO migrator.sync_rejects (entity, key, line, error) VALUES ($1, $2, $3, $4) \
				ON CONFLICT (entity, key) DO UPDATE SET line = EXCLUDED.line, error = EXCLUDED.error, last_failed_at = now()",
				&[&stream.entity.name(), &key, &line, &error],
			)
			.await?;
		transaction.execute("UPDATE migrator.sync_progress SET done = done + 1 WHERE stream = $1", &[&stream.name()]).await?;
		transaction.commit().await?;
		Ok(())
	}

	async fn with_retry<F, Fut>(operation: F) -> anyhow::Result<()>
	where
		F: Fn() -> Fut,
		Fut: Future<Output = anyhow::Result<()>>,
	{
		let mut attempt = 1;
		loop {
			match operation().await {
				Ok(()) => return Ok(()),
				Err(error) if attempt < MAX_ATTEMPTS && is_transient(&error) => {
					let delay = RETRY_BASE_DELAY * 2u32.pow(attempt - 1);
					eprintln!(
						"[sync] error transitorio (intento {attempt}/{MAX_ATTEMPTS}), reintento en {}ms: {error:#}",
						delay.as_millis()
					);
					tokio::time::sleep(delay).await;
					attempt += 1;
				}
				Err(error) => return Err(error),
			}
		}
	}
}

impl DeltaApplier for PostgresDeltaApplier {
	// Un error de datos en un upsert parte el lote por la mitad hasta aislar la fila
	// culpable, que va a migrator.sync_rejects y se reintenta en el próximo objetivo.
	async fn apply(&self, stream: DeltaStream, items: Vec<Vec<u8>>) -> anyhow::Result<()> {
		let mut pending = vec![(0, items.len())];
		while let Some((start, end)) = pending.pop() {
			let slice = &items[start..end];
			match Self::with_retry(|| self.commit_batch(stream, slice)).await {
				Ok(()) => self.limiter.consume(u32::try_from(slice.len()).unwrap_or(u32::MAX)).await,
				Err(error) if stream.op == DeltaOp::Upsert && is_data_error(&error) => {
					if let [only] = slice {
						Self::with_retry(|| self.commit_reject(stream, only, &error)).await?;
						self.rejected.fetch_add(1, Ordering::Relaxed);
					} else {
						let middle = start + slice.len().div_ceil(2);
						pending.push((middle, end));
						pending.push((start, middle));
					}
				}
				Err(error) => return Err(error),
			}
		}
		Ok(())
	}
}
