use std::sync::Arc;
use std::time::Duration;

use crate::config::DatabaseConfig;
use crate::db::connect::connect_dedicated;
use crate::shared::log_event::log_warning;

const LOCK_NAME: &str = "document-list-migrator:sync";
const HEARTBEAT: Duration = Duration::from_secs(20);

pub struct SyncLock {
	client: Arc<tokio_postgres::Client>,
	heartbeat: tokio::task::JoinHandle<()>,
}

impl SyncLock {
	/// # Errors
	/// Falla si no se puede liberar el lock; Postgres lo suelta igual al cerrar la conexión.
	pub async fn release(self) -> anyhow::Result<()> {
		self.heartbeat.abort();
		self.client.execute("SELECT pg_advisory_unlock(hashtext($1))", &[&LOCK_NAME]).await?;
		Ok(())
	}
}

// Advisory lock de sesión: evita dos corridas a la vez (programada + manual). Si el
// proceso muere, Postgres lo libera al cerrarse la conexión.
/// # Errors
/// Falla si no se puede conectar o consultar el lock.
pub async fn acquire_sync_lock(database: &DatabaseConfig) -> anyhow::Result<Option<SyncLock>> {
	let client = Arc::new(connect_dedicated(database).await?);
	let locked: bool = client.query_one("SELECT pg_try_advisory_lock(hashtext($1)) AS locked", &[&LOCK_NAME]).await?.try_get("locked")?;
	if !locked {
		return Ok(None);
	}

	// Mantiene viva la conexión (y con ella el lock) durante toda la corrida.
	let heartbeat = tokio::spawn({
		let client = Arc::clone(&client);
		async move {
			let mut ticker = tokio::time::interval(HEARTBEAT);
			ticker.tick().await;
			loop {
				ticker.tick().await;
				if let Err(error) = client.simple_query("SELECT 1").await {
					log_warning("error", "lock", &format!("heartbeat del lock falló: {error}"));
				}
			}
		}
	});
	Ok(Some(SyncLock { client, heartbeat }))
}
