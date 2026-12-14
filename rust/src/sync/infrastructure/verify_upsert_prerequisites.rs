use anyhow::{Context, bail};
use deadpool_postgres::Pool;

use crate::shared::log_event::log_warning;
use crate::sync::domain::entity::Entity;
use crate::sync::infrastructure::persona_tables::{persona_table, quote};

// El upsert necesita la PK (ON CONFLICT). La versión anterior del migrador la dropeaba
// durante la carga masiva: si una corrida vieja murió a mitad, la tabla puede no tenerla.
// No se recrea sola porque ADD PRIMARY KEY bloquea la tabla mientras indexa.
/// # Errors
/// Falla si falta una tabla o no tiene PRIMARY KEY.
pub async fn verify_upsert_prerequisites(pool: &Pool) -> anyhow::Result<()> {
	let client = pool.get().await?;
	for entity in Entity::ALL {
		let table = persona_table(entity).table;
		let row = client
			.query_opt(
				"SELECT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = c.oid AND contype = 'p') AS has_pk, \
				c.relpersistence::text AS persistence FROM pg_class c WHERE c.oid = to_regclass($1::text)",
				&[&format!("public.{}", quote(table))],
			)
			.await?
			.with_context(|| format!("falta la tabla {table}"))?;
		if !row.try_get::<_, bool>("has_pk")? {
			bail!("{table} no tiene PRIMARY KEY: recrearla (y deduplicar) antes de sincronizar");
		}
		if row.try_get::<_, String>("persistence")? == "u" {
			log_warning(
				"warn",
				"unlogged-table",
				&format!(
					"{table} es UNLOGGED (resto de la carga masiva vieja): un crash de la BD la vacía. Corregir con ALTER TABLE ... SET LOGGED en una ventana de mantenimiento"
				),
			);
		}
	}
	Ok(())
}
