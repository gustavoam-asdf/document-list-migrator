use std::path::PathBuf;
use std::str::FromStr;

use anyhow::{Context, bail};

pub struct DatabaseConfig {
	pub host: String,
	pub port: u16,
	pub user: String,
	pub password: String,
	pub name: String,
	// Cifra sin verificar el CA (RDS firma con su propia CA), como `sslmode=require`.
	pub use_ssl: bool,
}

pub struct RedisConfig {
	pub host: String,
	pub port: u16,
	pub password: Option<String>,
	pub db: i64,
	pub use_ssl: bool,
}

pub struct SnapshotConfig {
	pub bucket: String,
	pub region: String,
	pub prefix: String,
	// Solo para S3 compatibles fuera de AWS (MinIO en local).
	pub endpoint: Option<String>,
}

pub struct Config {
	pub database: DatabaseConfig,
	pub redis: RedisConfig,
	pub snapshot: SnapshotConfig,
	pub padron_url: String,
	pub files_dir: PathBuf,
	// Filas por transacción al aplicar el delta: lotes cortos = locks de fila breves.
	pub sync_batch_rows: usize,
	// Tope de filas/s escritas en la BD (dni + ruc). 0 = sin límite.
	pub sync_max_rows_per_sec: u32,
	// Volcado de la BD: bloques de 8 KB por consulta y tope de filas/s leídas. 0 = sin límite.
	pub baseline_page_blocks: u32,
	pub baseline_max_rows_per_sec: u32,
	// Último recurso manual: delta contra un volcado de la BD aunque haya snapshot.
	pub force_database_baseline: bool,
	pub memory_sample_ms: u64,
	// Memoria de cada ordenamiento en curso (dni y ruc ordenan a la vez).
	pub sort_buffer_bytes: usize,
	pub ubigeo_force_refresh: bool,
}

fn optional(name: &str) -> Option<String> {
	std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn required(name: &str) -> anyhow::Result<String> {
	optional(name).with_context(|| format!("falta la variable {name}"))
}

fn number<T: FromStr>(name: &str, default: T) -> anyhow::Result<T>
where
	T::Err: std::error::Error + Send + Sync + 'static,
{
	match optional(name) {
		Some(raw) => raw.parse().with_context(|| format!("{name} no es un número válido: {raw:?}")),
		None => Ok(default),
	}
}

// "512M", "1G", "65536K" o bytes a secas: el mismo formato que aceptaba `sort -S`.
fn byte_size(name: &str, default: usize) -> anyhow::Result<usize> {
	let Some(raw) = optional(name) else {
		return Ok(default);
	};
	let (digits, unit) = match raw.find(|c: char| !c.is_ascii_digit()) {
		Some(at) => raw.split_at(at),
		None => (raw.as_str(), ""),
	};
	let shift = match unit.to_ascii_uppercase().as_str() {
		"" => 0,
		"K" => 10,
		"M" => 20,
		"G" => 30,
		_ => bail!("{name} no es un tamaño válido: {raw:?}"),
	};
	let value: usize = digits.parse().with_context(|| format!("{name} no es un tamaño válido: {raw:?}"))?;
	value.checked_shl(shift).filter(|bytes| bytes >> shift == value).with_context(|| format!("{name} es demasiado grande: {raw:?}"))
}

fn flag(name: &str) -> bool {
	optional(name).as_deref() == Some("true")
}

impl Config {
	/// # Errors
	/// Falla si falta una variable requerida o un número no es válido.
	pub fn from_env() -> anyhow::Result<Self> {
		let bucket = optional("MIGRATOR_SNAPSHOT_BUCKET");
		let region = optional("MIGRATOR_SNAPSHOT_REGION").or_else(|| optional("AWS_REGION"));
		let (Some(bucket), Some(region)) = (bucket, region) else {
			bail!("faltan MIGRATOR_SNAPSHOT_BUCKET / MIGRATOR_SNAPSHOT_REGION");
		};
		let cwd = std::env::current_dir().context("no se pudo leer el directorio actual")?;

		Ok(Self {
			database: DatabaseConfig {
				host: required("DATABASE_HOST")?,
				port: number("DATABASE_PORT", 5432)?,
				user: required("DATABASE_USER")?,
				password: required("DATABASE_PASSWORD")?,
				name: required("DATABASE_NAME")?,
				use_ssl: flag("DATABASE_USE_SSL"),
			},
			redis: RedisConfig {
				host: required("REDIS_HOST")?,
				port: number("REDIS_PORT", 6379)?,
				password: optional("REDIS_PASSWORD"),
				db: number("REDIS_DB", 0)?,
				use_ssl: flag("REDIS_USE_SSL"),
			},
			snapshot: SnapshotConfig {
				bucket,
				region,
				prefix: optional("MIGRATOR_SNAPSHOT_PREFIX").unwrap_or_else(|| "snapshots".to_owned()),
				endpoint: optional("MIGRATOR_SNAPSHOT_ENDPOINT"),
			},
			padron_url: optional("MIGRATOR_PADRON_URL").unwrap_or_else(|| "http://www2.sunat.gob.pe/padron_reducido_ruc.zip".to_owned()),
			files_dir: cwd.join("files"),
			sync_batch_rows: number("MIGRATOR_SYNC_BATCH_ROWS", 20_000)?,
			sync_max_rows_per_sec: number("MIGRATOR_SYNC_MAX_ROWS_PER_SEC", 20_000)?,
			baseline_page_blocks: number("MIGRATOR_BASELINE_PAGE_BLOCKS", 2048)?,
			baseline_max_rows_per_sec: number("MIGRATOR_BASELINE_MAX_ROWS_PER_SEC", 100_000)?,
			force_database_baseline: flag("MIGRATOR_FORCE_DATABASE_BASELINE"),
			memory_sample_ms: number("MIGRATOR_MEMORY_SAMPLE_MS", 0)?,
			sort_buffer_bytes: byte_size("MIGRATOR_SORT_BUFFER", 256 * 1024 * 1024)?,
			ubigeo_force_refresh: flag("UBIGEO_FORCE_REFRESH"),
		})
	}

	#[must_use]
	pub fn snapshot_work_dir(&self) -> PathBuf {
		self.files_dir.join("snapshot")
	}

	#[must_use]
	pub fn baseline_work_dir(&self) -> PathBuf {
		self.files_dir.join("baseline")
	}

	#[must_use]
	pub fn snapshot_cache_dir(&self) -> PathBuf {
		self.files_dir.join("snapshot-cache")
	}

	#[must_use]
	pub fn rejects_dir(&self) -> PathBuf {
		self.files_dir.join("rejects")
	}
}
