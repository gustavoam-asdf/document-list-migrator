use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use anyhow::Context;
use deadpool_postgres::Pool;
use futures_util::StreamExt;
use tokio::io::{AsyncWriteExt, BufWriter};

use crate::shared::rate_limiter::RateLimiter;
use crate::stream::file_line_reader::FileLineReader;
use crate::sync::application::database_baseline::DatabaseBaseline;
use crate::sync::domain::entity::Entity;
use crate::sync::domain::line_reader::BoxLineReader;
use crate::sync::infrastructure::persona_tables::{persona_table, quote};
use crate::sync::infrastructure::sort_settings::SortSettings;
use crate::sync::infrastructure::sort_tsv_by_key::sort_tsv_by_key;

const WRITE_BUFFER_BYTES: usize = 8 * 1024 * 1024;

// Último recurso: el baseline es lo que la BD tiene hoy. Solo lee.
// - Por rangos de bloques físicos (`ctid`, TID Range Scan, Postgres 14+): lecturas
//   contiguas en orden de disco. Paginar por la PK saltaba por todo el heap (lecturas
//   aleatorias) y llevó la RDS al techo de IOPS.
// - COPY TO STDOUT en streaming por una conexión del pool: memoria constante, y el
//   formato es el COPY TO del servidor, idéntico al del snapshot.
// La salida queda en orden físico: la ordena el sort del contenedor.
pub struct PostgresDatabaseBaseline {
	pub pool: Pool,
	pub work_dir: PathBuf,
	// Bloques de 8 KB por consulta (2048 ≈ 16 MB de tabla).
	pub page_blocks: u32,
	// Compartido por los volcados concurrentes: el tope de filas/s vale para el total.
	pub limiter: Arc<RateLimiter>,
	pub sort: Arc<SortSettings>,
}

impl DatabaseBaseline for PostgresDatabaseBaseline {
	async fn dump(&self, entity: Entity) -> anyhow::Result<BoxLineReader> {
		let spec = persona_table(entity);
		tokio::fs::create_dir_all(&self.work_dir).await?;
		let raw = self.work_dir.join(format!("{}.dump.tsv", entity.name()));
		let sorted = self.work_dir.join(format!("{}.tsv", entity.name()));
		let columns = spec.columns.iter().map(|c| quote(c)).collect::<Vec<_>>().join(", ");
		let table = quote(spec.table);

		let start = Instant::now();
		let client = self.pool.get().await?;
		// Leído al empezar: el migrador tiene el lock de sync y el api no escribe en estas
		// tablas, así que no aparecen filas nuevas en bloques posteriores durante el volcado.
		let total_blocks: i32 = client
			.query_one(
				"SELECT (pg_relation_size($1::text::regclass) / current_setting('block_size')::bigint)::int AS blocks",
				&[&format!("public.{table}")],
			)
			.await?
			.try_get("blocks")
			.with_context(|| format!("volcado: no se pudo leer el tamaño de {}", spec.table))?;
		let total_blocks = u32::try_from(total_blocks)?;

		let mut file = BufWriter::with_capacity(WRITE_BUFFER_BYTES, tokio::fs::File::create(&raw).await?);
		let (mut rows, mut queries) = (0u64, 0u32);
		let mut first = 0u32;
		while first < total_blocks {
			let last = first.saturating_add(self.page_blocks);
			let copy =
				format!("COPY (SELECT {columns} FROM {table} WHERE ctid >= '({first},0)'::tid AND ctid < '({last},0)'::tid) TO STDOUT");
			let stream = client.copy_out(&copy).await?;
			let mut stream = std::pin::pin!(stream);
			let mut copied = 0u32;
			while let Some(chunk) = stream.next().await {
				let chunk = chunk?;
				copied += u32::try_from(bytecount_newlines(&chunk))?;
				file.write_all(&chunk).await?;
			}
			rows += u64::from(copied);
			queries += 1;
			self.limiter.consume(copied).await;
			first = last;
		}
		file.flush().await?;
		drop(file);
		drop(client);

		let (raw_path, sorted_path, tmp_dir, sort) =
			(raw.clone(), sorted.clone(), self.work_dir.join(format!("tmp-{}", entity.name())), Arc::clone(&self.sort));
		tokio::task::spawn_blocking(move || sort_tsv_by_key(&raw_path, &sorted_path, &tmp_dir, &sort))
			.await
			.context("el sort del volcado terminó con pánico")??;
		println!(
			"[sync] volcado de {}: {rows} filas, {total_blocks} bloques en {queries} consultas, {}ms",
			spec.table,
			start.elapsed().as_millis()
		);
		Ok(Box::new(FileLineReader::open(&sorted)?))
	}
}

// COPY text escapa los saltos de línea dentro de los campos: cada "\n" es una fila.
fn bytecount_newlines(chunk: &[u8]) -> usize {
	memchr::memchr_iter(b'\n', chunk).count()
}
