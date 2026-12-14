use std::time::{Duration, Instant};

use anyhow::Context;
use deadpool_postgres::Pool;

const ATTEMPTS: u32 = 3;
const RETRY_DELAY: Duration = Duration::from_secs(1);

async fn ping_once(pool: &Pool) -> anyhow::Result<String> {
	let start = Instant::now();
	let client = pool.get().await?;
	let row = client
		.query_one(
			"SELECT pg_backend_pid() AS pid, current_setting('server_version') AS version, current_setting('max_connections') AS max_connections",
			&[],
		)
		.await?;
	let pid: i32 = row.try_get("pid")?;
	let version: String = row.try_get("version")?;
	let max_connections: String = row.try_get("max_connections")?;
	Ok(format!("pid={pid} version={version} max_connections={max_connections} latency={}ms", start.elapsed().as_millis()))
}

// Round-trip antes de tocar la base. Reintenta con backoff lineal: cubre "BD arrancando".
/// # Errors
/// Falla si la BD no responde tras los reintentos.
pub async fn ping_db(pool: &Pool) -> anyhow::Result<()> {
	let mut last_error = None;
	for attempt in 1..=ATTEMPTS {
		match ping_once(pool).await {
			Ok(summary) => {
				println!("[primary] ping OK | {summary}");
				return Ok(());
			}
			Err(error) => {
				eprintln!("[primary] ping attempt {attempt}/{ATTEMPTS} failed: {error:#}");
				last_error = Some(error);
				if attempt < ATTEMPTS {
					tokio::time::sleep(RETRY_DELAY * attempt).await;
				}
			}
		}
	}
	Err(last_error.context("ping sin intentos")?).context(format!("[primary] ping failed after {ATTEMPTS} attempts"))
}

// Falla rápido si el schema no está desplegado o si conectamos a la base equivocada.
/// # Errors
/// Falla si falta alguna de las tablas.
pub async fn verify_tables(pool: &Pool, tables: &[&str]) -> anyhow::Result<()> {
	let client = pool.get().await?;
	let mut missing = Vec::new();
	for table in tables {
		let row = client
			.query_one(
				"SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = $1) AS exists",
				&[table],
			)
			.await?;
		if !row.try_get::<_, bool>("exists")? {
			missing.push(*table);
		}
	}
	if !missing.is_empty() {
		anyhow::bail!("[primary] missing required tables: {}", missing.join(", "));
	}
	println!("[primary] tables verified: {}", tables.join(", "));
	Ok(())
}
