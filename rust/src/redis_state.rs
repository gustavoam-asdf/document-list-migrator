use anyhow::Context;
use chrono::{DateTime, SecondsFormat, Utc};
use redis::{AsyncCommands, ConnectionAddr, IntoConnectionInfo, RedisConnectionInfo};
use serde_json::json;

use crate::config::RedisConfig;

const STATE_KEY: &str = "document-list:update-data-state";

// `lastUpdateAt` es la `fecha_actualizacion` que muestra el api: "verificado contra SUNAT
// al". `isUpdating: true` ya no se escribe: la sincronización no deja tablas vacías.
/// # Errors
/// Falla si no se puede conectar a Redis o escribir la clave.
pub async fn write_update_state(config: &RedisConfig, last_update_at: DateTime<Utc>) -> anyhow::Result<()> {
	let addr = if config.use_ssl {
		ConnectionAddr::TcpTls { host: config.host.clone(), port: config.port, insecure: false, tls_params: None }
	} else {
		ConnectionAddr::Tcp(config.host.clone(), config.port)
	};
	let mut settings = RedisConnectionInfo::default().set_db(config.db);
	if let Some(password) = &config.password {
		settings = settings.set_password(password);
	}
	let info = addr.into_connection_info()?.set_redis_settings(settings);
	let client = redis::Client::open(info).context("configuración de Redis inválida")?;
	let mut connection = client.get_multiplexed_async_connection().await.context("no se pudo conectar a Redis")?;
	let state = json!({
		"isUpdating": false,
		"lastUpdateAt": last_update_at.to_rfc3339_opts(SecondsFormat::Millis, true),
	});
	let () = connection.set(STATE_KEY, state.to_string()).await.context("SET del estado en Redis falló")?;
	Ok(())
}
